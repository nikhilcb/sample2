
"""
Inventory Agent Orchestration Module.

This module serves as the main entry point for the Inventory Agent workflow.
It processes line items received from the Email Agent and coordinates the
complete inventory data retrieval and persistence process using Azure Service
Bus, Denodo MCP, and the application database.

The Inventory Agent performs the following operations:
    1. Receives line items extracted by the Email Agent.

    2. Sends the line items in batches to the configured Inventory Requestn Queue in Azure Service Bus.

    3. Checks the availability of the Denodo MCP server before initiating inventory data retrieval.

    4. Invokes the Denodo worker to:
           - Read line items from the Inventory Request Queue.
           - Retrieve inventory data for the corresponding part numbers from Denodo MCP.
           - Enrich the line items with the retrieved inventory data.
           - Send the enriched line items to the Inventory Response Queue.

    5. Processes line items from the Inventory Response Queue and inserts
       the inventory information into the appropriate database tables.

    6. Retries database processing for line items that could not be successfully inserted during the initial attempt.

    7. Tracks and logs the number of successful and failed line items throughout the inventory processing workflow.



Main Functions:
    invoke_inventory(line_items_list):
        Main entry point for the Inventory Agent. Sends incoming line items
        to the request queue, initiates Denodo inventory data retrieval, and
        triggers database processing.

    insert_data_in_all_DB_tables_with_retry():
        Processes inventory data from the response queue and retries database
        insertion when failed line items remain.

Author:
    Balaram Mallah

Last Updated:
    02 September 2026

    
"""


import os
import logging
import asyncio
import traceback
import traceback


from service.mq_service import ServiceBusQueueManager
from denodo_tool import inventory_agent_denodo_worker

from denodo_tool import denodo_mcp
from agent_framework import Agent, tool


from service.kv_service import LoadSecrets
config = LoadSecrets.load()
SERVICEBUS_NAMESPACE= config["SERVICEBUS_NAMESPACE"]
SERVICEBUS_CONNECTION_STR = config["SERVICEBUS_CONNECTION_STR"]
SERVICEBUS_REQUEST_QUEUE_NAME = config["SERVICEBUS_REQUEST_QUEUE_NAME"]
SERVICEBUS_RESPONSE_QUEUE_NAME = config["SERVICEBUS_RESPONSE_QUEUE_NAME"]


from datetime import datetime, UTC
from datamodels.data_models import AuditLogsTable
from audit_logger import AuditCollector
import executor_context


db_config = {
    "host":  config["HOST"],
    "database": config["DBNAME"],
    "user": config["USER"],
    "password": config["PASSWORD"],
    "port": config["PORT"],
    "sslmode": "require",
    "connect_timeout": 5
}

audit_table = AuditLogsTable(db_config=db_config)

# logging.basicConfig(level=logging.INFO,format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",force = True)
# logging.getLogger("azure").setLevel(logging.WARNING)
# logging.getLogger("httpx").setLevel(logging.WARNING)
# logging.getLogger("azure.servicebus").setLevel(logging.WARNING)

# import os
# import logging
# os.makedirs("logs", exist_ok=True)
# logging.basicConfig(
#     level=logging.INFO,
#     format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
#     handlers=[
#         logging.FileHandler("logs/application.log", encoding="utf-8"),
#         logging.StreamHandler()
#     ],
#     force=True,)

LOGGER = logging.getLogger(__name__)



async def insert_data_in_all_DB_tables_with_retry():

    """
    invoke inventory_agent_denodo_worker to insert data in DB Tables
    """

    max_attempts = 1
    final_sucess_event_count= 0
    final_fail_event_count = 0
    for attempt in range(1, max_attempts + 1):

        LOGGER.info("Starting Inventory Agent Denodo worker to insert data in DB attempt %s/%s",attempt,max_attempts)

        sucess_event_count, fail_event_count =  await inventory_agent_denodo_worker.invoke_insert_data_in_db_tables()

        LOGGER.info("Attempt %s completed fr Inventory Agent invoke_insert_data_in_db_tables. Success=%s, Failed=%s",attempt,sucess_event_count,fail_event_count)
        final_sucess_event_count = final_sucess_event_count + int(sucess_event_count)
        final_fail_event_count =   int(fail_event_count)
        print(f"\n\n-------------------------------{final_sucess_event_count= }; {final_fail_event_count=}")
        if final_fail_event_count == 0:
            LOGGER.info("All line items data inserted to DB Tables. Stopping retry process.")
            return final_sucess_event_count, final_fail_event_count

        if attempt < max_attempts:
            LOGGER.warning("%s Line items failed to insert data in DB Tables. Waiting 30 seconds before retry.",fail_event_count)
            await asyncio.sleep(30)
               
    LOGGER.error("Maximum retry attempts (%s) reached for Inventory Agent invoke_insert_data_in_db_tables. Remaining failed Line items=%s",max_attempts,fail_event_count)
    return final_sucess_event_count, final_fail_event_count

# ✅ MAIN WORKFLOW
@tool
async def invoke_mcp_data_download_and_summery():
    """
    Entty point of inventory data download from denodo mcp and Summery generation
    """

    audit = AuditCollector(session_id=executor_context.SESSION_ID)

    sucess_event_count = 0
    fail_event_count = 0
    sucess_count_data_download_from_mcp = 0
    fail_count_data_download_from_mcp = 0
    empty_marklogic_data_partnumbers =[]
    try:
        data_downloading_status = "Fail"
        data_downloading_message = "MCP data download failed"
        audit.add(
        agent="InventoryAgent",
        user_query_request=f"MCP data download starting",
        status="Starting",
        timestamp_start = datetime.now(UTC))
        ## =================================================
        ## Download inventory data from denodo MCP
        ## =================================================
        ##tool_name = "denodo_engineering_run_vql_query"    #### "Denod_Manulenquiry-denodo_engineering_run_vql_query"
        denodo_mcp_server_availability = await denodo_mcp.check_denodo_mcp_server_availability()
        LOGGER.info(f"MCP session status through LiteLLM = {denodo_mcp_server_availability}")
        if denodo_mcp_server_availability:
            loop_break = False
            batch_size = 80
            while not loop_break:
                sucess_data_download, fail_data_download, empty_data_partnumbers = await inventory_agent_denodo_worker.invoke_inventory_data_download_from_Denodo_MCP(batch_size= batch_size)
                
                if (sucess_data_download + fail_data_download) == 0:
                    loop_break= True

                sucess_count_data_download_from_mcp = sucess_count_data_download_from_mcp + sucess_data_download
                fail_count_data_download_from_mcp = fail_count_data_download_from_mcp + fail_data_download
                empty_marklogic_data_partnumbers.extend(empty_data_partnumbers)

            data_downloading_status = "Completed"
            data_downloading_message = f"MCP data download status; Sucess: {sucess_count_data_download_from_mcp}, Fail: {fail_count_data_download_from_mcp}"


        audit.add(
        agent="InventoryAgent",
        user_query_request=f"MCP server availability : {denodo_mcp_server_availability}, Tool not available",
        status="Completed",
        timestamp_start = datetime.now(UTC))


        audit.add(
        agent="InventoryAgent",
        user_query_request=data_downloading_message,
        status=data_downloading_status,
        remarks= f"Partnumbers with no data = {empty_marklogic_data_partnumbers}",
        timestamp_end=datetime.now(UTC)
        )

        
        ## =================================================
        ## Insert all inventory data to DB Tables
        ## =================================================

        audit.add(
        agent="InventoryAgent",
        user_query_request=f"Inserting data to DB Tables",
        status="Starting",
        timestamp_start = datetime.now(UTC))

        ##sucess_event_count,fail_event_count = await insert_data_in_all_DB_tables_with_retry()
        sucess_event_count,fail_event_count  =  await inventory_agent_denodo_worker.invoke_insert_data_in_db_tables()


        LOGGER.info(f"Sucess line items count for data download from Denodo mcp : {sucess_count_data_download_from_mcp}")
        LOGGER.info(f"Failed line items count for data download from Denodo mcp : {fail_count_data_download_from_mcp}")
        LOGGER.error(f"Data downloading failed for part numbers  : {empty_marklogic_data_partnumbers}")


        LOGGER.info(f"Sucess line items count uploaded to DB : {sucess_event_count}")
        LOGGER.info(f"Failed line items count uploaded to DB: {fail_event_count}")

        audit.add(
        agent="InventoryAgent",
        user_query_request=f"Sucess line items count uploaded to DB : {sucess_event_count}",
        status="Completed",
        timestamp_start = datetime.now(UTC))

        audit.add(
        agent="InventoryAgent",
        user_query_request= f"Failed line items count uploaded to DB: {fail_event_count}",
        status="Completed",
        timestamp_start = datetime.now(UTC))

        
        audit.add(
        agent="InventoryAgent",
        user_query_request=f"Inserting data to DB Tables Completed",
        status="Completed",
        timestamp_end = datetime.now(UTC))

    except Exception as ex:
        LOGGER.error(f"Error in running inventory Agent: {ex} \n",exc_info=True)


    audit_table.bulk_insert(audit.get_records())
    audit.clear()
    return f"sucess_lineitems_count: {sucess_event_count}, failed_lineitems_count: {fail_event_count}"




async def push_lineitems_to_servicebus_queue(line_items_list):
    """
    Push all line items comming from email agent Servicebus Queue
    """
    status = False
    
    try:
        ## =================================================
        ## Send all lineitem to MQ service bus "inventory-request-queue" 
        ## =================================================
        audit = AuditCollector(session_id=executor_context.SESSION_ID)

        audit.add(
        agent="EmailAgent",
        user_query_request=f"Total line items extracted from Email Agent = {len(line_items_list)}",
        status="Completed",
        timestamp_start = datetime.now(UTC))

        LOGGER.info(f"Total line items extracted from Email Agent = {len(line_items_list)}")
        #mq_service_bus = ServiceBusQueueManager(connection_string=SERVICEBUS_CONNECTION_STR)
        batch_size = 100
        all_mail_ids_from_email_agent = []
        for i in range(0, len(line_items_list), batch_size):
            batch = line_items_list[i:i + batch_size]
            batch_mail_ids_ = [item.get('Mail_id','')  for item in batch]
            all_mail_ids_from_email_agent.extend(batch_mail_ids_)
            mq_service_bus = ServiceBusQueueManager(namespace=SERVICEBUS_NAMESPACE)
            send_response =  await mq_service_bus.send_list_to_queue(SERVICEBUS_REQUEST_QUEUE_NAME,batch)
            await mq_service_bus.close()   

        unique_mail_ids_from_email_agent= list(set(all_mail_ids_from_email_agent)) 
        LOGGER.info(f"All Line items uploaded to MQ Servicebus = {SERVICEBUS_REQUEST_QUEUE_NAME}")
        LOGGER.info(f"All mail ids from email agent = {unique_mail_ids_from_email_agent}")
        audit.add(
        agent="InventoryAgent",
        user_query_request=f"All Line items uploaded to MQ Servicebus = {SERVICEBUS_REQUEST_QUEUE_NAME}",
        status="Completed",
        remarks= f"All mail ids from email agent = {unique_mail_ids_from_email_agent}",
        timestamp_start = datetime.now(UTC))

        audit_table.bulk_insert(audit.get_records())
        audit.clear()

        status = True
    except Exception as ex:
        LOGGER.error(f"Error in uploading Line items in MQ Servicebus {SERVICEBUS_REQUEST_QUEUE_NAME}: {ex} \n",exc_info=True)

    return status



test_parts_json =[
        {
            "partnumber": "TC/999390",
            "quantity": '6',
            "enquiry_line_item_id": 5533220,
            "Mail_id": "AAMkADdjN2YxOTExLTIzZWQtNDlkOC04Y2I0LTMwMjQ1MTk1OTZkYQBGAAAAAAALt3MXl6HdQasiy2zPDOySBwDOFwaG0dLzTrFODHZXL3uKAAAikORwAABDvD1QRXq9Taj5pYv7l8O1AAQ0g-4hAAA="

        }]


test_parts_json = [{'Mail_id': '3a598e40-5322-4749-9a51-bd66e25af812', 'partnumber': '00804300', 'quantity': '2', 'country': 'India', 'enquiry_line_item_id': 6313230, 'country_list': 'India'},
{'Mail_id': '5072b606-c871-4218-aeb7-a6009314e856', 'partnumber': 'DTR0021152532', 'quantity': '1', 'country': 'India', 'enquiry_line_item_id': 9410078, 'country_list': 'India'},
 {'Mail_id': '5072b606-c871-4218-aeb7-a6009314e856', 'partnumber': '1282220', 'quantity': '5', 'country': 'India', 'enquiry_line_item_id': 6937535, 'country_list': 'India'},
 {'Mail_id': '5072b606-c871-4218-aeb7-a6009314e856', 'partnumber': '1317903', 'quantity': '5', 'country': 'India', 'enquiry_line_item_id': 5066463, 'country_list': 'India'},
{'Mail_id': '5072b606-c871-4218-aeb7-a6009314e856', 'partnumber': '1326151', 'quantity': '5', 'country': 'India', 'enquiry_line_item_id': 3215228, 'country_list': 'India'},
{'Mail_id': '5072b606-c871-4218-aeb7-a6009314e856', 'partnumber': '1387495', 'quantity': '5', 'country': 'India', 'enquiry_line_item_id': 9013570, 'country_list': 'India'},
 {'Mail_id': '5072b606-c871-4218-aeb7-a6009314e856', 'partnumber': 'DTR0021152524', 'quantity': '1', 'country': 'India', 'enquiry_line_item_id': 6818295, 'country_list': 'India'},
{'Mail_id': '5072b606-c871-4218-aeb7-a6009314e856', 'partnumber': '5851701706666', 'quantity': '1', 'country': 'India', 'enquiry_line_item_id': 7189344, 'country_list': 'India'},
{'Mail_id': '5072b606-c871-4218-aeb7-a6009314e856', 'partnumber': 'DTRF150228', 'quantity': '1', 'country': 'India', 'enquiry_line_item_id': 3958281, 'country_list': 'India'}]

test_parts_json = test_parts_json[:4]
async def main():
    # import json
    # with open("all_line_items.json", "r", encoding="utf-8") as f:
    #     line_items = json.load(f)  

    # print(len(line_items))
    #line_items = line_items[:10]
    # line_items = [{
    #     "partnumber": "TC3EGK498420A0107",
    #     "quantity": "1",
    #     "enquiry_line_item_id": "6f860f47-1caf-4723-afd0-2ef3d474f574",
    #     "Mail_id": "827f3d84-791c-4d8a-a57e-f88330d5be39",
    #     "enquiry_id": "fbce403a-1c60-44b2-a8e6-1af6c6f4dc63",
    #     "material_id": "2bf74032-f78e-46f1-b2a9-6969e84195a7"
    # }]
    await push_lineitems_to_servicebus_queue(test_parts_json)
    #await invoke_mcp_data_download_and_summery()
 
if __name__ == "__main__":
    asyncio.run(main())  

