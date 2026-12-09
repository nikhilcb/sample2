import os, sys
import re
import json
from uuid import uuid4
from collections import deque
from dotenv import load_dotenv
from datetime import datetime, timedelta, timezone, UTC
from ingetion_tools.logger import logger
from ingetion_tools.graph_client import GraphClient
from datamodels.data_models import EnquiryLineItemAgent, EnquiryAgent, EmailMetadata
from ingetion_tools.yaml_loader import load_site_emails, get_emails_for_country, get_emails_to_ignore_for_country
from bs4 import BeautifulSoup
import html  # important
import traceback
from azure.storage.blob import BlobServiceClient
from service.kv_service import LoadSecrets
import executor_context
from audit_logger import AuditCollector
from datamodels.data_models import AuditLogsTable
from email import policy
from email.parser import BytesParser

config = LoadSecrets.load()

# Load environment variables from .env file
sys.path.append(os.path.dirname(os.path.dirname(__file__)))
# load_dotenv()

# STORAGE_ACCOUNT_URL = os.getenv("AZURE_STORAGE_ACCOUNT_URL")
# STORAGE_ACCOUNT_KEY = os.getenv("AZURE_STORAGE_ACCOUNT_KEY")
# AZURE_STORAGE_ACCOUNT_NAME = os.getenv("AZURE_STORAGE_ACCOUNT_NAME")
# CONTAINER_NAME = os.getenv("CONTAINER_NAME")

STORAGE_ACCOUNT_URL = config["AZURE_STORAGE_ACCOUNT_URL"]
STORAGE_ACCOUNT_KEY = config["AZURE_STORAGE_ACCOUNT_KEY"]
AZURE_STORAGE_ACCOUNT_NAME = config["AZURE_STORAGE_ACCOUNT_NAME"]
CONTAINER_NAME = config["CONTAINER_NAME"]
CUTOFF_DAYS = config["CUTOFF_DAYS"]
# CUTOFF_DAYS = 2

db_config = {
    "host":  config["HOST"],
    "database": config["DBNAME"],
    "user": config["USER"],
    "password": config["PASSWORD"],
    "port": config["PORT"],
    "sslmode": "require",
    "connect_timeout": 5
}

enquiry_agent = EnquiryAgent(db_config=db_config)
class MailProcessor:

    def __init__(self, token, storage, sharepoint_storage, audit):
        self.client = GraphClient(token)
        self.storage = storage
        self.sharepoint_storage = sharepoint_storage
        self.db_config = db_config
        self.audit = audit

        # In-memory dedup cache
        self.processed_cache = set()

    # Dynamic cutoff - For initial run
    def get_cutoff_date(self):
        cutoff = datetime.now(timezone.utc) - timedelta(days=CUTOFF_DAYS)
        return cutoff.strftime("%Y-%m-%dT00:00:00Z")

    # Extract partition date
    def extract_date_parts(self, mail):
        try:
            dt = mail.get("receivedDateTime")
            parsed = datetime.strptime(dt, "%Y-%m-%dT%H:%M:%SZ")
        except Exception:
            parsed = datetime.now(timezone.utc)

        return (
            parsed.strftime("%Y"),
            parsed.strftime("%m"),
            parsed.strftime("%d")
        )

    # DEDUP LOGIC
    def is_already_processed(self, mailbox, email_id, country):

        # First check cache (fast)
        if email_id in self.processed_cache:
            return True

        # Fallback to blob search - this needs to be fixed by index file or by db cehck
        exists = self.storage.email_exists(country, mailbox, email_id)

        if exists:
            self.processed_cache.add(email_id)

        return exists

    # Entry point
    def process_mailbox(self, mailbox, country):
        ingestion_start = datetime.now(UTC)
        self.audit.add(
            agent="IngestionAgent",
            user_query_request=f"Start ingestion for mailbox {mailbox}",
            status="",
            timestamp_start=ingestion_start,
            execution_status="Started",
            tool_name="Graph API",
            tool_type="API",
            remarks="Processing of Inbox started here"
        )
        logger.info(f"Processing mailbox: {mailbox}")

        # Reset cache per mailbox
        self.processed_cache = set()

        inbox = self.client.get_json(
            f"https://graph.microsoft.com/v1.0/users/{mailbox}/mailFolders/inbox"
        )

        queue = deque()

        queue.append(
            (
                inbox.get("id",""),
                "Inbox"
            )
        )

        total_folders = 0

        while queue:

            folder_id, folder_path = queue.popleft()

            total_folders += 1

            logger.info(
                f"Processing folder #{total_folders}: {folder_path}"
            )

            # Process emails of current folder
            self.process_single_folder(
                mailbox,
                folder_id,
                country,
                folder_path
            )

            # Discover child folders
            children_url = (
                f"https://graph.microsoft.com/v1.0/users/"
                f"{mailbox}/mailFolders/{folder_id}/childFolders"
            )

            while children_url:

                response = self.client.get_json(children_url)

                if not response:
                    break

                for child in response.get("value", []):
                    
                    display_name = child.get(
                        "displayName",
                        "UnknownFolder"
                    )
                    queue.append(
                        (
                            child["id"],
                            f"{folder_path}/{display_name}"
                        )
                    )

                children_url = response.get("@odata.nextLink")

        logger.info(
            f"Mailbox processing completed. "
            f"Total folders={total_folders}"
        )
        self.audit.add(
            agent="IngestionAgent",
            user_query_request=f"Start ingestion for mailbox {mailbox}",
            status="Success",
            timestamp_start=ingestion_start,
            timestamp_end=datetime.now(UTC),
            execution_status="Completed",
            tool_name="Outlook Graph API",
            tool_type="API",
            remarks="Processing of Inbox completed"
        )

    # Hybrid processing (Cutoff + Delta)
    def process_single_folder(
        self,
        mailbox,
        folder_id,
        country,
        folder_path
    ):

        delta_key = f"{mailbox}_{folder_id}"

        try:

            delta_link = self.storage.read_delta(delta_key)

            # FIRST TIME SYNC
            if not delta_link:
                first_sync_start = datetime.now(UTC)
                self.audit.add(
                    agent="IngestionAgent",
                    user_query_request=f"First time folder sync for folder_id {folder_id}",
                    status="",
                    timestamp_start=first_sync_start,
                    sub_process="Folderwise Processing",
                    execution_status="Started",
                    tool_name="Graph API",
                    tool_type="API"
                )
                logger.info(
                    f"No delta -> first sync: {delta_key}"
                )

                cutoff = self.get_cutoff_date()

                url = (
                    f"https://graph.microsoft.com/v1.0/users/"
                    f"{mailbox}/mailFolders/{folder_id}/messages"
                    f"?$select=id,receivedDateTime,"
                    f"hasAttachments,internetMessageId,"
                    f"subject,bodyPreview,importance,"
                    f"conversationId,isRead,"
                    f"from,toRecipients,ccRecipients,"
                    f"bccRecipients,replyTo,body,webLink"
                    f"&$filter=receivedDateTime ge {cutoff}"
                )
                logger.info(f"graph message url:= {url}\n")
                while url:

                    response = self.client.get_json(url)
                    logger.info("response mail_processor:",response)

                    if not response:
                        break

                    for mail in response.get("value", []):

                        self.process_email(
                            mailbox,
                            mail,
                            country,
                            folder_path
                        )

                    url = response.get("@odata.nextLink")

                logger.info(
                    f"Initializing delta: {delta_key}"
                )
                delta_cutoff = (datetime.now(timezone.utc) - timedelta(days=3)).strftime("%Y-%m-%dT00:00:00Z")

                delta_url = (
                    f"https://graph.microsoft.com/v1.0/users/"
                    f"{mailbox}/mailFolders/{folder_id}/messages/delta?$filter=receivedDateTime ge {delta_cutoff}"
                )
                
                logger.info(
                    f"Starting delta initialization for folder: "
                    f"{folder_path}"
                )
                page_count = 0

                while delta_url:
                    page_count += 1

                    logger.info(
                        f"Delta page {page_count} for {folder_path}"
                    )

                    delta_res = self.client.get_json(delta_url)
                    
                    logger.info(
                        f"Delta response received: {folder_path}"
                    )

                    if not delta_res:
                        break
                    next_link = delta_res.get("@odata.nextLink")
                    delta_link = delta_res.get("@odata.deltaLink")

                    if next_link:
                        delta_url = next_link
                    else:
                        delta_url = None
                        if delta_link:
                            logger.info(f"writing delta link to blob: {delta_link}")
                            self.storage.write_delta(
                                delta_key,
                                delta_link
                            )
                self.audit.add(
                    agent="IngestionAgent",
                    user_query_request=f"First time folder sync for folder_id {folder_id}",
                    status="",
                    timestamp_start=first_sync_start,
                    timestamp_end=datetime.now(UTC),
                    sub_process="Folderwise Processing",
                    execution_status="Completed",
                    tool_name="Graph API",
                    tool_type="API"
                )
            # DELTA MODE
            else:
                delta_sync_started_at = datetime.now(UTC)
                self.audit.add(
                    agent="IngestionAgent",
                    user_query_request=f"delta folder sync for folder_id {folder_id}",
                    status="",
                    timestamp_start=delta_sync_started_at,
                    sub_process="Folderwise Processing",
                    execution_status="Started",
                    tool_name="Graph API",
                    tool_type="API"
                )
                logger.info(f"Using delta: {delta_key}")
                # print(f"Using delta: {delta_key}")

                url = delta_link

                while url:

                    response = self.client.get_json(url)

                    if not response:
                        break

                    for mail in response.get("value", []):

                        self.process_email(
                            mailbox,
                            mail,
                            country,
                            folder_path
                        )

                    next_link = response.get("@odata.nextLink")
                    new_delta_link = response.get("@odata.deltaLink")

                    if next_link:

                        url = next_link

                    else:

                        url = None

                        if new_delta_link:
                            logger.info(f"new delta link to blob: {new_delta_link}")
                            self.storage.write_delta(
                                delta_key,
                                new_delta_link
                            )
                self.audit.add(
                    agent="IngestionAgent",
                    user_query_request=f"delta folder sync for folder_id {folder_id}",
                    status="",
                    timestamp_start=delta_sync_started_at,
                    timestamp_end=datetime.now(UTC),
                    sub_process="Folderwise Processing",
                    execution_status="Completed",
                    tool_name="Graph API",
                    tool_type="API"
                )
        except Exception as e:
            self.audit.add(
                agent="IngestionAgent",
                user_query_request=f"delta folder sync for folder_id {folder_id}",
                status="",
                timestamp_start=delta_sync_started_at,
                timestamp_end=datetime.now(UTC),
                exception_log=str(e),
                sub_process="Folderwise Processing",
                execution_status="Failed",
                tool_name="Graph API",
                tool_type="API"
            )
            if "DELTA_INVALID" in str(e):

                logger.warning(
                    f"Delta invalid -> resetting: {delta_key}"
                )

                self.storage.write_delta(
                    delta_key,
                    ""
                )

                return

            else:

                logger.error(
                    f"Folder processing failed: {e}"
                )
                logger.error(f"full traceback info: {traceback.format_exc()}")
                return

    # Process email
    def process_email(self, mailbox, mail, country, folder_path):
        email_ingestion_started_at = datetime.now(UTC)
        mail_id = str(uuid4())
        mail["mail_id"] = mail_id
        year, month, day = self.extract_date_parts(mail)
        day_key = f"{year}-{month}-{day}"

        email_id = mail.get("id")
        sites = load_site_emails("ingetion_tools/site-email-config.yaml")
        self.audit.add(
            agent="IngestionAgent",
            user_query_request=f"Ingest email",
            status="",
            timestamp_start=email_ingestion_started_at,
            db_email_id=mail_id,
            outlook_email_id=email_id,
            sub_process="Email metadata ingestion",
            execution_status="Started",
            tool_name="Graph API",
            tool_type="API",
        )

        ignored_senders = get_emails_to_ignore_for_country(sites, country)
        ignore_ingestion = True
        try:
            if self.is_already_processed(mailbox, mail_id, country):
                logger.info(f"Skipping duplicate: {mail}")
                return
            # 1. Skip deleted/minimal payloads
            if "@removed" in mail:
                print(f"⚠️ Skipping deleted email: {mail.get('id')}")
                return
            if not mail.get('from'): #or not mail.get("hasAttachments"):
                print(f"⚠️ Skipping as minimal changes from non-ingested mail: {mail.get('id')}")
                return
            year, month, day = self.extract_date_parts(mail)

            base_path = (
                f"{country}/{mailbox}/{folder_path}/"
                f"year={year}/month={month}/day={day}/{mail_id}"
            )
            view_path = (
                f"{country}/{mailbox}/email-view/{mail_id}"
            )
            sender = mail.get("from", {}).get("emailAddress", {}).get("address")
            mail_subject = str(mail.get("subject"))
            
            strings_to_ignore = [
                "offene aufträge",
                "open orders",
                "open order",
                "rechnung",
                "invoice",
                "missing po for invoice",
                "fehlende po zur rechnung",
                "order confirmation",
                "bestellung",
                "purchase order",
                "purchase orders",
                "Auftragsbestätigung",
                "Anfragebestätigung",
                "request confirmation",
                "Auftrag",
                "Bestellung",
                "Auslieferung",
                "Lieferung",
                "Lieferschein",
                "Lieferfreigabe",
                "Rechnung",
                "Rechnungsbeleg"
          ]

            subject_lower = mail_subject.lower()

            has_ignored_text = any(
                s.lower() in subject_lower
                for s in strings_to_ignore
            )

            # Matches: PO 4102281924, po 12345, PO:123456, etc.
            has_po_number = bool(
                re.search(r"\bpo\s*[:\-]?\s*\d+\b", mail_subject, re.IGNORECASE)
            )
            sharepoint_link = None
            self.audit.add(
                agent="IngestionAgent",
                user_query_request=f"Ingest email",
                status="",
                timestamp_start=email_ingestion_started_at,
                timestamp_end=datetime.now(UTC),
                db_email_id=mail_id,
                outlook_email_id=email_id,
                sub_process="Email metadata ingestion",
                execution_status="Processing",
                tool_name="Database",
                database_operation="Insert",
                table_name="email_metadata",
            )
            record_inserted = self.insert_email_metadata(
                mailbox=mailbox,
                mail=mail,
                country=country,
                ignore_ingestion=ignore_ingestion,
                sender=sender,
            )
            if record_inserted:
                self.audit.add(
                    agent="IngestionAgent",
                    user_query_request=f"Ingest email",
                    status="",
                    timestamp_start=email_ingestion_started_at,
                    timestamp_end=datetime.now(UTC),
                    db_email_id=mail_id,
                    outlook_email_id=email_id,
                    execution_status="Completed",
                    tool_name="Graph API",
                    tool_type="API",
                )

            if (
                sender not in ignored_senders
                and not has_ignored_text
                and not has_po_number
                and record_inserted
            ):
                ignore_ingestion = False
                logger.info(f"uploading metadata to blob: {base_path}/email_metadata.json")
                self.storage.upload_metadata(
                    f"{base_path}/email_metadata.json",
                    mail
                )
                self.storage.upload_metadata(
                    f"{view_path}/email_metadata.json",
                    mail
                )
                sharepoint_response = self.sharepoint_storage.upload_file(f"{CONTAINER_NAME}/{view_path}", "email_metadata.json", json.dumps(mail))
                if sharepoint_response and not sharepoint_link:
                    sharepoint_link = sharepoint_response["webUrl"].rsplit("/", 1)[0]
                
                self.process_attachments(mailbox, email_id, base_path, view_path)

                # add to cache after successful processing
                self.processed_cache.add(mail_id)

                body = mail.get("body", {})
                html_content = body.get("content", "")

                if html_content:
                    self.storage.upload_html(
                        f"{base_path}/email_view.html",
                        html_content
                    )
                    self.storage.upload_html(
                        f"{view_path}/email_view.html",
                        html_content
                    )
                    self.sharepoint_storage.upload_file(f"{CONTAINER_NAME}/{view_path}", "email_view.html", html_content)
                self.update_email_metadata(
                    mail_id=mail_id,
                    view_path=view_path,
                    sharepoint_link=sharepoint_link,
                )

        except Exception as e:
            
            self.audit.add(
                agent="IngestionAgent",
                user_query_request="",
                status="",
                timestamp_start=email_ingestion_started_at,
                timestamp_end=datetime.now(UTC),
                db_email_id=None,
                outlook_email_id=mail.get("id"),
                execution_status="Failed",
                tool_name="Graph API",
                tool_type="API",
                exception_log=str(e)
            )
            logger.error(f"Email failed: {email_id} → {e}")
            logger.error(f"Email failed: {mail_id} → {e}")
            error_traceback = f"full traceback info: {traceback.format_exc()}"
            logger.error(error_traceback)

    # Attachments
    def process_attachments(self, mailbox, email_id, base_path, view_path):
        try:
            attachment_processing_started_at = datetime.now(UTC)
            self.audit.add(
                agent="IngestionAgent",
                user_query_request=f"Ingest Attachments",
                status="",
                timestamp_start=attachment_processing_started_at,
                outlook_email_id=email_id,
                sub_process="attachment ingestion",
                execution_status="Started",
                tool_name="Graph API",
                tool_type="API",
                remarks=view_path
            )
            counter = [1]
            url = f"https://graph.microsoft.com/v1.0/users/{mailbox}/messages/{email_id}/attachments"
            response = self.client.get_json(url)
            for att in response.get("value", []):
                if att.get("contentType") == "message/rfc822" or att["@odata.type"]=="#microsoft.graph.itemAttachment":
                    attachment_id = att["id"]

                    mime_url = (
                        f"https://graph.microsoft.com/v1.0/"
                        f"users/{mailbox}/messages/"
                        f"{email_id}/attachments/"
                        f"{attachment_id}/$value"
                    )
                    content = self.client.get_binary(mime_url)
                    nested_name = (
                        f"outlook_item_"
                        f"{counter[0]}"
                    )

                    counter[0] += 1
                    self.process_eml_bytes(
                        base_path=base_path,
                        view_path=view_path,
                        eml_bytes=content,
                        email_name=nested_name,
                        counter=counter
                    )            
                else:
                    if att.get("isInline") and att.get("size", 0) < 30 * 1024:
                        continue
                    if not att.get("contentType"):
                        continue
                    content_url = (
                        f"https://graph.microsoft.com/v1.0/users/{mailbox}/messages/"
                        f"{email_id}/attachments/{att['id']}/$value"
                    )

                    content = self.client.get_binary(content_url)

                    self.storage.upload_attachment(base_path, att["name"], content)
                    self.storage.upload_attachment(view_path, att["name"], content)
                    self.sharepoint_storage.upload_file(f"{CONTAINER_NAME}/{view_path}", att["name"], content)
            self.audit.add(
            agent="IngestionAgent",
            user_query_request=f"Ingest Attachments",
            status="",
            timestamp_start=attachment_processing_started_at,
            timestamp_end=datetime.now(UTC),
            outlook_email_id=email_id,
            sub_process="attachment ingestion",
            execution_status="Success",
            tool_name="Graph API",
            tool_type="API",
            remarks=view_path
        )
        except Exception as e:
            logger.exception(f"Error during processing attachment for {mailbox}: {email_id}")

    def extract_body_content(self, html_content):
        try:
            html_content = html_content.get("content")

            # Step 1: Decode HTML entities
            decoded_html = html.unescape(html_content)

            marker = '<div id="divRplyFwdMsg">'

            idx = decoded_html.find(marker)

            if idx != -1:
                decoded_html = decoded_html[:idx]

            # Step 2: Parse with BeautifulSoup
            soup = BeautifulSoup(decoded_html, "lxml")

            # Step 3: Extract clean text
            text_content = soup.get_text(separator="\n", strip=True)
            return text_content
        except Exception as e:
            logger.error(f"Exception occured while parsing the html: {e}")
            return html_content.get("content")

    def insert_email_metadata(
        self,
        mailbox,
        mail,
        country,
        ignore_ingestion,
        sender,
    ):
        if "@removed" in mail:
            return

        mail_id = mail.get("mail_id")

        try:
            data_to_insert = {
                "mail_id": mail_id,
                "site_email": mailbox,
                "country": country,
                "received_date_time": mail.get("receivedDateTime"),
                "has_attachments": mail.get("hasAttachments", False),
                "internet_message_id": mail.get("internetMessageId"),
                "subject": mail.get("subject"),
                "body_content": self.extract_body_content(mail.get("body")),
                "importance": mail.get("importance"),
                "conversation_id": mail.get("conversationId"),
                "sender": sender,
                "to_recipients": json.dumps(mail.get("toRecipients", [])),
                "cc_recipients": json.dumps(mail.get("ccRecipients", [])),
                "bcc_recipients": json.dumps(mail.get("bccRecipients", [])),
                "reply_to": json.dumps(mail.get("replyTo", [])),
                "is_ignored": ignore_ingestion,
                "is_deleted": False,
                "email_body_view": None,
                "attachments_link": None,
                "sharepoint_email_view_link": None,
            }

            email_metadata_client = EmailMetadata(db_config=db_config)

            insertion_status = email_metadata_client.insert_data(
                data_to_insert
            )

            if insertion_status:
                logger.info(
                    f"Metadata insertion successful for email: {mail_id}"
                )
                return True

        except Exception as e:
            logger.error(
                f"❌ Insert failed for {mail_id}: {e}"
            )
    
    def update_email_metadata(
        self,
        mail_id,
        view_path,
        sharepoint_link,
    ):
        try:
            html_blob_path = f"{view_path}/email_view.html"

            html_url = self.storage.generate_sas_url(
                account_name=AZURE_STORAGE_ACCOUNT_NAME,
                container_name=CONTAINER_NAME,
                blob_path=html_blob_path,
                account_key=STORAGE_ACCOUNT_KEY,
            )

            attachments_folder_path = (
                f"{view_path}/attachments/"
            )

            blobs_list = self.storage.list_attachments(
                name_starts_with=attachments_folder_path
            )

            attachment_urls = []

            for blob in blobs_list:
                blob_path = blob.name

                sas_url = self.storage.generate_sas_url(
                    account_name=AZURE_STORAGE_ACCOUNT_NAME,
                    container_name=CONTAINER_NAME,
                    blob_path=blob_path,
                    account_key=STORAGE_ACCOUNT_KEY,
                )

                attachment_urls.append(
                    {
                        "file_name":
                            blob_path.split("/")[-1]
                            .split("_", 1)[-1],
                        "url": sas_url,
                    }
                )

            update_data = {
                "is_ignored": False,
                "email_body_view": html_url,
                "attachments_link": str(attachment_urls),
                "sharepoint_email_view_link": sharepoint_link,
            }

            email_metadata_client = EmailMetadata(
                db_config=db_config
            )

            update_status = (
                email_metadata_client.update_data(
                    mail_id,
                    update_data,
                )
            )

            if update_status:
                logger.info(
                    f"Metadata update successful for email: {mail_id}"
                )

        except Exception as e:
            logger.error(
                f"❌ Metadata update failed for {mail_id}: {e}"
            )
    # =====================================================
    # RECURSIVE EMAIL PROCESSOR
    # =====================================================
    def process_eml_bytes(
        self,
        base_path,
        view_path,
        eml_bytes,
        email_name,
        counter
    ):
        try:
            msg = BytesParser(
                policy=policy.default
            ).parsebytes(eml_bytes)

            # ====================================
            # Extract HTML / Text
            # ====================================

            html_body = ""

            for part in msg.walk():

                if part.get_content_type() == "text/html":

                    try:
                        html_body = part.get_content()
                        break

                    except Exception:
                        pass

            if not html_body:

                for part in msg.walk():

                    if part.get_content_type() == "text/plain":

                        try:
                            html_body = (
                                "<pre>"
                                + part.get_content()
                                + "</pre>"
                            )
                            break

                        except Exception:
                            pass

            self.storage.upload_html(f"{view_path}/{email_name}.html", html_body)
            self.storage.upload_html(f"{base_path}/{email_name}.html", html_body)
            self.sharepoint_storage.upload_file(f"{CONTAINER_NAME}/{view_path}", f"{email_name}.html", html_body)

            # ====================================
            # Save Metadata
            # ====================================

            metadata = {
                "subject": msg.get("Subject"),
                "from": msg.get("From"),
                "to": msg.get("To"),
                "cc": msg.get("Cc"),
                "date": msg.get("Date"),
                "attachments": []
            }

            # ====================================
            # Extract Attachments
            # ====================================

            attachment_index = 1

            for part in msg.walk():

                filename = part.get_filename()

                content_type = (
                    part.get_content_type()
                )
                # --------------------------------
                # Nested email
                # --------------------------------

                if (
                    content_type
                    == "message/rfc822"
                ):

                    nested_payload = (
                        part.get_payload(0)
                    )

                    if nested_payload:

                        nested_bytes = (
                            nested_payload.as_bytes()
                        )

                        nested_name = (
                            f"nested_email_"
                            f"{counter[0]}"
                        )

                        counter[0] += 1

                        self.process_eml_bytes(
                            base_path,
                            view_path,
                            nested_bytes,
                            nested_name,
                            counter
                        )

                # --------------------------------
                # Normal attachment
                # --------------------------------

                elif filename:

                    payload = part.get_payload(
                        decode=True
                    )

                    if payload:
                        if len(payload) >= 30*1024:
                            self.storage.upload_attachment(base_path, f"{email_name}_{filename}", payload)
                            self.storage.upload_attachment(view_path, f"{email_name}_{filename}", payload)
                            self.sharepoint_storage.upload_file(f"{CONTAINER_NAME}/{view_path}", f"{email_name}_{filename}", payload)

                            metadata[
                                "attachments"
                            ].append(
                                {
                                    "filename": filename,
                                    "contentType": content_type
                                }
                            )

                            attachment_index += 1

            self.storage.upload_metadata(f"{base_path}/{email_name}_metadata.json", metadata)
            self.storage.upload_metadata(f"{view_path}/{email_name}_metadata.json", metadata)
            self.sharepoint_storage.upload_file(f"{CONTAINER_NAME}/{view_path}", f"{email_name}_metadata.json", json.dumps(metadata))

        except Exception as e:
            print(
                f"Failed processing "
                f"{email_name}: {e}"
            )
            logger.error(f"Email as an attachment processing failed: {str(e)} base_path: {base_path}")
