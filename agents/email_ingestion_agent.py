from ingetion_tools.token_manager import get_access_token
from ingetion_tools.yaml_loader import load_site_emails, get_emails_for_country
from ingetion_tools.storage_manager import StorageManager
from ingetion_tools.mail_processor import MailProcessor
from ingetion_tools.sharepoint_manager import SharePointStorage

from datetime import datetime, UTC
import requests, os
from dotenv import load_dotenv
from service.kv_service import LoadSecrets
from ingetion_tools.logger import logger
import executor_context
from audit_logger import AuditCollector
from datamodels.data_models import AuditLogsTable

config = LoadSecrets.load()

# load_dotenv()
# AZURE_CONNECTION_STRING = os.getenv("AZURE_CONNECTION_STRING")

AZURE_STORAGE_ACCOUNT_URL = config["AZURE_STORAGE_ACCOUNT_URL"]
CONTAINER_NAME = config["CONTAINER_NAME"]
db_config = {
    "host":  config["HOST"],
    "database": config["DBNAME"],
    "user": config["USER"],
    "password": config["PASSWORD"],
    "port": config["PORT"],
    "sslmode": "require",
    "connect_timeout": 5
}
# from agent_framework import Agent, tool

audit_table = AuditLogsTable(db_config)


def invoke_ingestion_tool(country):
    try:
        country = country

        sites = load_site_emails("ingetion_tools/site-email-config.yaml")
        mailboxes = get_emails_for_country(sites, country)
        audit = AuditCollector(session_id=executor_context.SESSION_ID)

        token = get_access_token()
        storage = StorageManager(AZURE_STORAGE_ACCOUNT_URL, CONTAINER_NAME)
        sharepoint_storage = SharePointStorage()
        processor = MailProcessor(token, storage, sharepoint_storage, audit)

        for mailbox in mailboxes:
            mailbox_start = datetime.now(UTC)
            audit.add(
                agent="IngestionAgent",
                user_query_request=f"Processing mailbox {mailbox}",
                status="Started",
                timestamp_start=mailbox_start
            )
            processor.process_mailbox(mailbox, country)
            audit.add(
                agent="IngestionAgent",
                user_query_request=f"Processing mailbox {mailbox}",
                status="Success",
                timestamp_start=mailbox_start,
                timestamp_end=datetime.now(UTC)
            )
            audit_table.bulk_insert(
                audit.get_records()
            )
            audit.clear()

        return True
    except Exception as e:
        logger.error(f"Email Ingestion Failed with exception (File: invoke_ingestion_tool): {e}")
        return False


if __name__ == "__main__":
    invoke_ingestion_tool("Germany1")
    