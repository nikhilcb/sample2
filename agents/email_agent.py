"""Optimized Email Agent for procurement extraction."""

import logging
import os
import sys
import time
from azure.storage.blob import BlobServiceClient
from dotenv import load_dotenv
from openai import AzureOpenAI
import tiktoken
import uuid
# from azure.ai.projects import AIProjectClient
from azure.identity import DefaultAzureCredential
from datetime import datetime, UTC
sys.path.append(os.path.dirname(os.path.dirname(__file__)))

from opentelemetry import trace
from agent_framework import Agent, tool

from tools.email_extraction_tools import (
    get_json_attachments_sets,
    extract_text_from_json,
    extract_text_from_attachments,
    extract_fields_from_email_body,
    extract_fields_from_attchments,
)
from utils.agent_utils import html_table_to_text
from service.kv_service import LoadSecrets
from agents.inventory_agent import push_lineitems_to_servicebus_queue
from utils.agent_utils import Extract_date, is_duplicate, move_folder_by_id
from itertools import zip_longest
import executor_context

config = LoadSecrets.load()

logging.getLogger("azure").setLevel(logging.WARNING)
logging.getLogger("httpx").setLevel(logging.WARNING)
LOGGER = logging.getLogger(__name__)

from datamodels.data_models import EnquiryLineItemAgent, EnquiryAgent, EnquirySummaryAgent, AuditLogsTable
from azure.monitor.opentelemetry import configure_azure_monitor
from audit_logger import AuditCollector
from dotenv import load_dotenv

# load_dotenv()
# connection_string = os.getenv("APPLICATIONINSIGHTS_CONNECTION_STRING")
# if not connection_string:
# 	raise RuntimeError(
# 		"Set APPLICATIONINSIGHTS_CONNECTION_STRING in the environment or .env file."
# 	)

connection_string = config["APPLICATIONINSIGHTS_CONNECTION_STRING"]

configure_azure_monitor(
	connection_string=connection_string,
	logger_name="manuel_enquiry",
	sampling_ratio=1.0
)
tracer = trace.get_tracer("manuel_enquiry")

AZURE_OPENAI_ENDPOINT = config["AZURE_OPENAI_ENDPOINT"]
AZURE_OPENAI_API_KEY = config["AZURE_OPENAI_API_KEY"]
AZURE_OPENAI_DEPLOYMENT = config["AZURE_OPENAI_DEPLOYMENT"]

STORAGE_ACCOUNT_URL = config["AZURE_STORAGE_ACCOUNT_URL"]
STORAGE_ACCOUNT_KEY = config["AZURE_STORAGE_ACCOUNT_KEY"]
CONTAINER_NAME = config["CONTAINER_NAME"]

openai_client = AzureOpenAI(
    api_version="2024-12-01-preview",
    azure_endpoint=AZURE_OPENAI_ENDPOINT,
    api_key=AZURE_OPENAI_API_KEY,
)

blob_service_client = BlobServiceClient(
    account_url=STORAGE_ACCOUNT_URL,
    credential=STORAGE_ACCOUNT_KEY,
)
container_client = blob_service_client.get_container_client(CONTAINER_NAME)
enc = tiktoken.get_encoding("o200k_base")


db_config = {
    "host":  config["HOST"],
    "database": config["DBNAME"],
    "user": config["USER"],
    "password": config["PASSWORD"],
    "port": config["PORT"],
    "sslmode": "require",
    "connect_timeout": 5
}
summary_addition = {"sonumber":"","customer":"","customer_name":"","estimated_sales_value": 0,"last_sales_price": 0, "estimated_sales_value_type":"","last_sales_date":"", "currency":"","plant_Code":"","global_stock":0, "order_category":"", "fleet_info":"","captivity_indicator":""}


line_item_agent = EnquiryLineItemAgent(db_config=db_config)
enquiry_agent = EnquiryAgent(db_config=db_config)
summary_agent = EnquirySummaryAgent(db_config=db_config)
audit_table = AuditLogsTable(db_config=db_config)

def _is_missing(value) -> bool:
    """Return True for empty/null-like extracted values."""
    if value is None:
        return True
    if isinstance(value, str):
        normalized = value.strip().lower()
        return normalized in {"", "null", "none", "na", "n/a"}
    return False

def _to_list(val):
    if isinstance(val, list):
        return val if val else [""]
    return [val if val is not None else ""]

def email_agent(blob_path_for_data:str, session_id:str):
    with tracer.start_as_current_span(session_id) as span:
        LOGGER.info("Email agent started for %s ",blob_path_for_data)
        status = False
        pdf_json_combo = get_json_attachments_sets(
            container_client,
            f"{blob_path_for_data}/Inbox",
        )
        LOGGER.info("Found %s attachment sets with JSON", len(pdf_json_combo))
        LOGGER.info("LIST: -- %s ",pdf_json_combo)
        results = []
        audit = AuditCollector(session_id=executor_context.SESSION_ID)

        for element in pdf_json_combo:
            with tracer.start_as_current_span("mail") as mail_span:
                start_mail_time = time.time()
                result = {}
                pdf_names_list = ""
                token_count = 0
                mail_id = ""
                

                if True: #element.get("folder","").split("/")[-1] == "AAMkADdjN2YxOTExLTIzZWQtNDlkOC04Y2I0LTMwMjQ1MTk1OTZkYQBGAAAAAAALt3MXl6HdQasiy2zPDOySBwDOFwaG0dLzTrFODHZXL3uKAAB1Tgu_AADnlY7cm5pdTK0I-00DHKwvAAPYOexoAAA=":

                    pdf_names = element.get("pdfs", [])
                    json_name = element.get("json", "")
                    try:
                        relevant_json = extract_text_from_json(json_name)
                        if not isinstance(relevant_json, dict):
                            LOGGER.warning("JSON is not a dict, skipping: %s", json_name)
                            relevant_json = {}
                        mail_subject = relevant_json.get("subject","")
                        mail_id = relevant_json.get("mail_id", "")
                        mail_body_html = relevant_json.get("body", "").get("content","")
                        audit.add(
                            agent="EmailAgent",
                            user_query_request=f"Processing mail_id strated {mail_id}",
                            status="Started",
                            timestamp_start = datetime.now(UTC)
                        )

                        mail_body_text = mail_subject+ " \n"
                        if mail_body_html:
                            try:
                                mail_body_text = mail_body_text+ html_table_to_text(mail_body_html)
                                if mail_body_text:
                                    LOGGER.info("Extracted mail body text from HTML")
                            except Exception as html_exc:
                                LOGGER.warning("Failed to parse HTML body: %s", html_exc)
                                mail_body_text = ""

                        failed_attachments = []
                        if pdf_names:
                            attachment_text = ""
                            for pdf_name in pdf_names:
                                LOGGER.info("Processing: %s", pdf_name.split("/")[-1])
                                pdf_names_list += pdf_name.split("/")[-1] + "|"
                                try:
                                    attachment_text += extract_text_from_attachments(pdf_name)
                                except Exception as exc:
                                    failed_attachments.append(pdf_name)
                                    LOGGER.warning(
                                        "Attachment extraction failed for %s: %s",
                                        pdf_name,
                                        attachment_text,
                                    )
                            end_mail_time_reading = time.time()

                            if attachment_text.strip():
                                token_count += len(enc.encode(attachment_text))
                                extracted, relevant_text = extract_fields_from_attchments(
                                openai_client,
                                AZURE_OPENAI_DEPLOYMENT,
                                attachment_text,
                                )

                            else:
                                LOGGER.warning("Attachments found. No data present:")
                        token_count += len(enc.encode(mail_body_text))
                        extracted_body = extract_fields_from_email_body(
                            openai_client,
                            AZURE_OPENAI_DEPLOYMENT,
                            mail_body_text,
                        )

                        if pdf_names:
                            if True:
                                extracted["Material Number"].extend(x for x in extracted_body["Material Number"] if x not in extracted["Material Number"])
                                # extracted["Material Number"].extend(extracted_body["Material Number"])
                                extracted["Manufacturer Article Number"].extend(extracted_body["Manufacturer Article Number"])
                                extracted["Product / Component Description"].extend(extracted_body["Product / Component Description"])
                                extracted["Quantity"].extend(extracted_body["Quantity"])
                                extracted["Unit"].extend(extracted_body["Unit"])
                                extracted["Document Number"].extend(extracted_body["Document Number"])
                                extracted["Place of delivery"].extend(extracted_body["Place of delivery"])
                        else:
                            extracted = extracted_body

                        # extracted_material_number = extracted["Material Number"]
                        extracted["Mail_id"] =  mail_id
                        
                        result["pdf_names"] = pdf_names
                        result["failed_attachments"] = failed_attachments
                        result["extracted_data"] = extracted
                        result["extracted_metadata"] = relevant_json
                        results.append(result)
                        audit.add(
                            agent="IngestionAgent",
                            user_query_request=f"Processing mail_id completed{mail_id}",
                            status="completed",
                            timestamp_end=datetime.now(UTC)
                        )

                    except Exception as exc:
                        LOGGER.error("Failed to process %s: %s", json_name or pdf_names, str(exc), exc_info=True)
                        span.record_exception(exc)
                        relevant_json = extract_text_from_json(json_name)
                        result["pdf_names"] = pdf_names
                        result["failed_attachments"] = []
                        result["extracted_data"] = {}
                        result["extracted_metadata"] = relevant_json
                        results.append(result)

                    end_mail_time = time.time()
                    total_time = round((end_mail_time - start_mail_time), 2)
                    LOGGER.info("Mail ID = %s",mail_id)
                    LOGGER.info("toatl time taken = %s",str(total_time))
                    LOGGER.info("total token consumed = %s", str(token_count))
                    mail_span.set_attribute("mail_id", mail_id)
                    mail_span.set_attribute("toatl_time_taken = %s", str(token_count))
                    mail_span.set_attribute("time_token_consumed",str(token_count))

        LOGGER.info("Email agent completed")
        status = "success"
        audit_table.bulk_insert(audit.get_records())
        audit.clear()
        return results, status

@tool
async def email_read_tool(site_name:str,emails:str):
    mcp_data_list = []
    session_id = "test"
    for email_box in emails.split(","):
        blob_path_for_data = site_name +"/"+email_box
        BLOB_PREFIX = blob_path_for_data
        LOGGER.info("Triggering email agent for %s",email_box)
        LOGGER.info("blob_path_for_data %s",blob_path_for_data)
        email_agent_start = time.time()
        email_data,email_status = email_agent(blob_path_for_data,session_id)
        LOGGER.info("✅ Email agent ran successfully for %s at time %s",email_box, str(time.time()))
        time_taken_email = round(time.time() - email_agent_start,2)
        Enquiry_status = "Processed"
        enquiry_data_insert_status = False
        count = 1
        for data in email_data:
            email = data.get("extracted_metadata","") if isinstance(data, dict) else {}
            move_folder_by_id(STORAGE_ACCOUNT_URL,STORAGE_ACCOUNT_KEY,CONTAINER_NAME,BLOB_PREFIX+"/Inbox",BLOB_PREFIX+"/Processing",email.get("mail_id",""))

            Enquiry_status_folder = list()
            Enquiry_id = str(uuid.uuid4()) #random.randint(1000000, 9999999)
            if isinstance(email, dict):
                Receiver_email =  ",".join(recipient.get("emailAddress", {}).get("address", "") for recipient in email.get("toRecipients", []) if recipient.get("emailAddress", {}).get("address"))
                email_data_insert = {
                    "Enquiry_id":Enquiry_id,
                    "Mail_id": email.get("mail_id", ""),
                    "Enquiry_date":Extract_date(email.get('receivedDateTime',"")),
                    "Enquiry_timestamp": email.get('receivedDateTime',""),
                    "Enquiry_status":Enquiry_status,
                    "Sender_email":email.get("from","").get("emailAddress","").get("address",""),
                    "Receiver_email": Receiver_email, #email.get("toRecipients","")[0].get("emailAddress","").get("address","") if type(email.get("toRecipients","")) == list else "",
                    "Mail_subject":email.get("subject",""),
                    "Enquiry_site_name":site_name,
                    "Email_link":email.get("webLink","")
                }
            
                enquiry_data_insert_status = enquiry_agent.insert_data(email_data_insert)

            if enquiry_data_insert_status: 
                email_field = data.get("extracted_data",{}) if isinstance(data,dict) else {}
                material_number = _to_list(email_field.get("Material Number",""))
                manufacturer_article_number = _to_list(email_field.get("Manufacturer Article Number",""))
                quantity = _to_list(email_field.get("Quantity",""))
                document_number = _to_list(email_field.get("Document Number", ""))
                places_of_delivery = _to_list(email_field.get("Place of delivery", ""))
                descriptions = _to_list(email_field.get("Product / Component Description", ""))
                units = _to_list(email_field.get("Unit", ""))
                manufacturer = _to_list(email_field.get("Manufacturer",""))
                delivery_date = _to_list(email_field.get("Delivery Date",""))

                for material_number, manufacturer_article_number, quantity, document_number, places_of_delivery, description, unit, manufacturer, delivery_date in zip_longest(
                    material_number, manufacturer_article_number, quantity, document_number, places_of_delivery, descriptions, units, manufacturer, delivery_date, fillvalue=""
                ):
                
                    mcp_data_dict = dict()
                    enquiry_line_item_id = str(uuid.uuid4())
                    data_enquery_line_item = {
                        "enquiry_line_item_id": enquiry_line_item_id,
                        "enquiry_id":Enquiry_id,
                        "enquiry_mail_id": email_field.get("Mail_id",""),
                        "alstom_enquiry_no": email_field.get("Request no / Inquiry No",""),
                        "material_no": material_number,
                        "manufacturer_article_number": manufacturer_article_number,
                        "manufacturer_name":manufacturer,
                        "document_number": document_number,
                        "quantity": quantity,
                        "unit": unit,
                        "delivery_address":places_of_delivery,
                        "offer_submission_deadline": email_field.get("Offer submission deadline",""),
                        "validity_period": email_field.get("Validity period",""),
                        "delivery_date":delivery_date,
                        "product_component_description": description,
                        "line_item_status":"Processed",
                        "mail_subject":email.get("subject","") if isinstance(email,dict) else ""
                    }

                    ## MCP data call
                    mcp_data_dict['Mail_id'] =  email_field.get("Mail_id","")
                    mcp_data_dict['partnumber'] =  material_number
                    mcp_data_dict['quantity'] = quantity
                    mcp_data_dict['country'] = site_name
                    mcp_data_dict['enquiry_line_item_id'] = data_enquery_line_item['enquiry_line_item_id']
                    mcp_data_dict['country_list'] = site_name

                    has_missing_required = all(
                        [
                            _is_missing(material_number),
                            _is_missing(manufacturer_article_number),
                            _is_missing(document_number),
                        ]
                    )

                    if _is_missing(material_number):
                        data_enquery_line_item['line_item_status'] = "TC"
                        Enquiry_status_folder.append("Exception")

                    if has_missing_required:
                        Enquiry_status_folder.append("Exception")
                    else:
                        Enquiry_status_folder.append("Processed")
                    
                    if is_duplicate(email_field.get("Mail_id",""),material_number,manufacturer_article_number,quantity,document_number) and not has_missing_required:
                        data_enquery_line_item["line_item_status"] = "Duplicate"
                        
                    data_summary_item = data_enquery_line_item | summary_addition
                    data_summary_item["enquiry_name"] = "E"+ str(count)
                    # quantity = str(data_summary_item.get('quantity', '')).replace(',', '').strip()

                    if not has_missing_required:
                        mcp_data_list.append(mcp_data_dict)
                        line_item_agent.insert_data(data_enquery_line_item)
                        summary_agent.insert_data(data_summary_item)

            count= count+1        
            print("count:",count)

            if "Exception" in Enquiry_status_folder and "Processed" in Enquiry_status_folder:
                enquiry_agent.update_enquiry_status(email.get("mail_id",""),"Partially Processed")
                move_folder_by_id(STORAGE_ACCOUNT_URL,STORAGE_ACCOUNT_KEY,CONTAINER_NAME,BLOB_PREFIX+"/Processing",BLOB_PREFIX+"/Exception",email.get("mail_id",""))
            elif "Exception" in Enquiry_status_folder:
                enquiry_agent.update_enquiry_status(email.get("mail_id",""),"Exception")
                move_folder_by_id(STORAGE_ACCOUNT_URL,STORAGE_ACCOUNT_KEY,CONTAINER_NAME,BLOB_PREFIX+"/Processing",BLOB_PREFIX+"/Exception",email.get("mail_id",""))
            else:
                move_folder_by_id(STORAGE_ACCOUNT_URL,STORAGE_ACCOUNT_KEY,CONTAINER_NAME,BLOB_PREFIX+"/Processing",BLOB_PREFIX+"/Processed",email.get("mail_id",""))


    inventory_start_time = time.time()
    inventory_status = await push_lineitems_to_servicebus_queue(mcp_data_list)
    print(" Data inserted successfully in service bus")

# async def main():
#     result = await email_read_tool("Germany", "Parts.Service.DE@alstomgroup.com")
#     print(result)


if __name__ == "__main__":
    import asyncio
    # blob_path_for_data = "India/App_Manual-Inquiry-Process@alstomgroup.com"
    blob_path_for_data = "Germany/Parts.Service.DE@alstomgroup.com"
    # blob_path_for_data = "Germany/BT_Ersatzteile_Kassel@alstomgroup.com"
    # blob_path_for_data = "Germany/BT_Ersatzteile_Mannheim@alstomgroup.com"
    # blob_path_for_data = "Germany/Drives.Hennigsdorf@alstomgroup.com"
    # blob_path_for_data = "Germany/global.traxxspares@alstomgroup.com"
    # blob_path_for_data = "Germany/dbparts.siegen@alstomgroup.com"

    results,_ = email_agent(blob_path_for_data,"abc")
    for r in results:
       data = r.get("extracted_data","")
       print('data->',data)
    # asyncio.run(main())


