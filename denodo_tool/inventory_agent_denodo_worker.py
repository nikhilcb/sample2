"""
    Inventory Agent Worker.

    This module manages inventory processing between Azure Service Bus,
    Denodo MCP, and the application database.

    Workflow:
        1. Read line-item messages from active and dead-letter request queues.
        2. Extract part numbers and retrieve inventory information from Denodo MCP.
        3. Enrich line items with inventory data and generate a material ID.
        4. Publish enriched line items to the response queue.
        5. Abandon messages when inventory data is unavailable so they can
        be retried in future runs.
        6. Read messages from active and dead-letter response queues.
        7. Insert inventory information into database tables.
        8. Update enquiry and enquiry line-item statuses.
        9. Automatically renew Service Bus message locks for long-running tasks.
    10. Log processing statistics, successes, failures, and retries.
"""

from azure.servicebus import ServiceBusMessage, TransportType, ServiceBusSubQueue
import json
import asyncio
import logging
from collections import Counter
from denodo_tool import denodo_mcp
from tools.mark_logic_db_data_uploader import insert_marklogic_data_to_db_for_one_partunmber
import os
from dotenv import load_dotenv
from azure.servicebus.aio import ServiceBusClient, AutoLockRenewer

from azure.identity.aio import DefaultAzureCredential
from azure.servicebus import TransportType
import pickle
import traceback
import uuid

# from datetime import datetime, UTC
# from datamodels.data_models import AuditLogsTable
# import executor_context
# from audit_logger import AuditCollector


from service.kv_service import LoadSecrets
config = LoadSecrets.load()
SERVICEBUS_CONNECTION_STR = config["SERVICEBUS_CONNECTION_STR"]
SERVICEBUS_NAMESPACE= config["SERVICEBUS_NAMESPACE"]

SERVICEBUS_REQUEST_QUEUE_NAME = config["SERVICEBUS_REQUEST_QUEUE_NAME"]
SERVICEBUS_RESPONSE_QUEUE_NAME = config["SERVICEBUS_RESPONSE_QUEUE_NAME"]

db_config = {
    "host":  config["HOST"],
    "database": config["DBNAME"],
    "user": config["USER"],
    "password": config["PASSWORD"],
    "port": config["PORT"],
    "sslmode": "require",
    "connect_timeout": 5
}

#audit_table = AuditLogsTable(db_config=db_config)

LOGGER = logging.getLogger(__name__)


#azure_default_credential = DefaultAzureCredential()

from datamodels.data_models import EnquiryAgent

Enquiry_agent = EnquiryAgent(db_config)



async def process_queue_messages_to_update_db_tables(receiver, queue_type="ACTIVE", batch_size = 20):
    """
        Process response queue messages and update database tables.

        Reads messages from the response queue, inserts inventory data into
        database tables, updates enquiry statuses, and completes
        successfully processed messages.

        Args:
            receiver:
                Azure Service Bus queue receiver.

            queue_type (str):
                Queue type being processed
                ("ACTIVE" or "DEAD_LETTER").

        Returns:
            tuple:
                success_event_count (int):
                    Successfully processed messages.

                fail_event_count (int):
                    Failed messages.

                all_failed_events (list):
                    Failed line-item payloads.
    """

    LOGGER.info(f"Processing {queue_type} ServiceBus Queue messages")

    success_event_count = 0
    fail_event_count = 0
    all_failed_events = []
 
    try:
        lock_renewer = AutoLockRenewer()
        loop_break_1 = False
        while True:
            messages = await receiver.receive_messages(max_message_count= batch_size,max_wait_time=5)
            if not messages or loop_break_1:
                break

            if  len(messages) < batch_size:
                loop_break_1 = True

            mail_id_mapped_line_items_dict = {}
            seen_mail_id = []

            for j, msg in enumerate(messages):
                LOGGER.info(f"Processing {queue_type}; message = {j + 1}/{len(messages)}")

                part_num = ""
                mail_id = ""
                try:
                    # Recommended if processing may take longer
                    lock_renewer.register(receiver,msg,max_lock_renewal_duration=800)

                    line_item = json.loads(b"".join(msg.body).decode("utf-8"))

                    part_num = line_item.get("partnumber", "")
                    mail_id = line_item.get("Mail_id", "")
                    inventory_data = line_item.get("marklogic_data", {})

                    if mail_id not in seen_mail_id:
                        mail_id_mapped_line_items_dict[mail_id] = []
                        seen_mail_id.append(mail_id)

                    # if not part_num:
                    #     LOGGER.info(f"Invalid Part Number found in Line item; Part Number = {part_num} deleting lineitem from MQ servicebus")
                        
                    #     # Removing message from queue
                    #     await receiver.complete_message(msg)
                    #     success_event_count += 1
                    #     continue

                    # -----------------------------------------
                    # No inventory data
                    # -----------------------------------------

                    if not inventory_data:
                        db_inserting_status,enquiry_line_item_status = await insert_marklogic_data_to_db_for_one_partunmber(inventory_data,line_item)
                        mail_id_mapped_line_items_dict[mail_id].append(enquiry_line_item_status)
                        #print(f"\n\n --------------------For partnumner == {part_num}, {db_inserting_status=}")
                        LOGGER.warning(f"For Partnumber = {part_num} No information collected from MarkLogic, Moving line item to Sucess Status")
                        
                        try:
                            await receiver.complete_message(msg)
                        except Exception:
                            LOGGER.exception(f"Failed to mark complete message Partnumber={part_num}")

                        success_event_count += 1
                        continue

                    # -----------------------------------------
                    # Insert into DB
                    # -----------------------------------------
                    db_inserting_status,enquiry_line_item_status = await insert_marklogic_data_to_db_for_one_partunmber(inventory_data,line_item)
                    #print(f"\n------------------- {db_inserting_status=}")
                    mail_id_mapped_line_items_dict[mail_id].append(enquiry_line_item_status)
                    if db_inserting_status == "Sucess":
                        

                        try:
                            await receiver.complete_message(msg)
                        except Exception:
                            LOGGER.exception(f"Failed to mark complete message Partnumber={part_num}")

                        success_event_count += 1
                        LOGGER.info(f"For Partnumber = {part_num} All Data inserted in DB for all Tables")

                    else:
                        fail_event_count += 1
                        all_failed_events.append(line_item)
                        LOGGER.warning(f"For Partnumber = {part_num} Failed Data insertion in DB, Moving line item to Failed Status")

                        try:
                            await receiver.abandon_message(msg)
                        except Exception:
                            LOGGER.exception(f"Failed to abandon message Partnumber={part_num}")

                except Exception as ex:

                    fail_event_count += 1
                    LOGGER.error(f"For Partnumber = {part_num} ;Error for Data insertion in DB: {ex}",exc_info=True)
                    try:
                        await receiver.abandon_message(msg)
                    except Exception:
                        LOGGER.exception(f"Failed to abandon message Partnumber={part_num}")
                    

            # -----------------------------------------
            # Update enquiry status
            # -----------------------------------------
            #print(f"{mail_id_mapped_line_items_dict=}")
            for mail_id, statuses in mail_id_mapped_line_items_dict.items():
                print(f"{mail_id=}")
                print(f"{statuses=}")
                if statuses and mail_id:
                    try:
                        last_enquiry_status = Enquiry_agent.get_enquiry_status(mail_id)
                        ## if last_enquiry_status == "Partially Processed":
                        ##     last_enquiry_status = "Processed"
                        if last_enquiry_status and last_enquiry_status in ['Partially Processed','TC','TC Priority'] :
                            statuses = [last_enquiry_status] + statuses
                    except Exception as ex:
                        LOGGER.exception(f"Failed in reading last_enquiry_status from enquiry table for mail_id : {mail_id}")
                        print("-----------Error---------------")
                        pass
                    print(f"{statuses=}")
                    if all(status == "Processed" for status in statuses):
                        enquiry_status = "Processed"
                    elif any(status == "TC Priority" for status in statuses):
                        enquiry_status = "TC Priority"
                    elif all(status == "TC" for status in statuses):
                        enquiry_status = "TC"
                    elif any(status == "Partially Processed" for status in statuses):
                        enquiry_status = "Partially Processed"
                    elif any(status == "Processed" for status in statuses):
                        enquiry_status = "Partially Processed"
                    else:
                        enquiry_status = "Exception"

                    print(f"{mail_id=}; {statuses=}; {enquiry_status=}")  

                    Enquiry_agent.update_enquiry_status(mail_id,enquiry_status)

    except Exception as ex:
        LOGGER.error(f"Error in processing {queue_type} messages: {ex}",exc_info=True)

    finally:
        await lock_renewer.close()

    return (
        success_event_count,
        fail_event_count,
        all_failed_events
    )


async def invoke_insert_data_in_db_tables():

    """
        Process response queue messages and insert inventory data into the database.

        Reads messages from active and dead-letter response queues,
        loads inventory information into database tables, and updates
        enquiry statuses.

        Returns:
            tuple:
                total_success_count (int):
                    Total successfully processed messages.

                total_fail_count (int):
                    Total failed messages.
    """

    LOGGER.info(f"-------- Inserting Data to DB Tables from response queue ={SERVICEBUS_RESPONSE_QUEUE_NAME} ----------")

    total_success_count = 0
    total_fail_count = 0
    all_failed_events = []
    try:
        azure_default_credential = DefaultAzureCredential()
        async with azure_default_credential:

            async with ServiceBusClient(
                fully_qualified_namespace=SERVICEBUS_NAMESPACE,
                credential=azure_default_credential,
                transport_type=TransportType.AmqpOverWebsocket
            ) as client:

                # ==================================================
                # 1. PROCESS ACTIVE QUEUE
                # ==================================================

                async with client.get_queue_receiver(
                    queue_name=SERVICEBUS_RESPONSE_QUEUE_NAME
                ) as active_receiver:

                    success_count, fail_count, failed_events = (
                        await process_queue_messages_to_update_db_tables(
                            active_receiver,
                            queue_type="ACTIVE"
                        )
                    )

                    total_success_count += success_count
                    total_fail_count += fail_count
                    all_failed_events.extend(failed_events)

                # ==================================================
                # 2. PROCESS DEAD-LETTER QUEUE
                # ==================================================

                LOGGER.info(f"-------- Processing Dead Letter Queue {SERVICEBUS_RESPONSE_QUEUE_NAME} ----------")

                async with client.get_queue_receiver(
                    queue_name=SERVICEBUS_RESPONSE_QUEUE_NAME,
                    sub_queue=ServiceBusSubQueue.DEAD_LETTER
                ) as dead_letter_receiver:

                    success_count, fail_count, failed_events = (
                        await process_queue_messages_to_update_db_tables(
                            dead_letter_receiver,
                            queue_type="DEAD_LETTER"
                        )
                    )

                    total_success_count += success_count
                    total_fail_count += fail_count
                    all_failed_events.extend(failed_events)

        LOGGER.info(
            f"Service Bus processing completed. "
            f"Success={total_success_count}, "
            f"Failed={total_fail_count}"
        )
    except Exception as ex:
        LOGGER.error(f"Error in inserting data in DB:: {ex}",exc_info=True)

    #print(f"{all_failed_events=}")
    ###Save
    # with open("local_files/all_failed_events_15_09.json", "w", encoding="utf-8") as file:
    #     json.dump(all_failed_events, file, indent=4,ensure_ascii=False)

    return total_success_count, total_fail_count



async def mcp_data_downloader_from_servicebus(all_part_numbers,request_queue_received_messages,batch_size = 50):

    """
        Download inventory data from Denodo MCP and publish enriched
        line items to the response queue.

        Part numbers are processed in batches and sent to Denodo MCP.
        Retrieved inventory data is attached to matching line items
        before publishing them to the response queue.

        Messages with valid part numbers but no inventory data are
        abandoned so they can be retried later.

        Args:
            all_part_numbers (list):
                Part numbers extracted from request messages.

            request_queue_received_messages (list):
                Request queue message metadata.

            batch_size (int):
                Denodo lookup batch size.

        Returns:
            tuple:
                sucess_event_count (int):
                    Successfully processed messages.

                fail_event_count (int):
                    Failed messages.

                empty_marklogic_data_partnumbers (list):
                    Part numbers for which no inventory data was found.
    """


    ## PART NUMBER STATISTICS
    #all_part_numbers = all_part_numbers[:100]
    counts_dict = Counter(all_part_numbers)
    unique_part_numbers = list(counts_dict.keys())
    total_count = len(all_part_numbers)
    unique_count = len(unique_part_numbers)
    duplicate_count = total_count - unique_count

    LOGGER.info(
        f"Data came at Denodo Worker : "
        f"Total Partnumbers count = {total_count}; "
        f"Unique count = {unique_count}; "
        f"Duplicate count = {duplicate_count}")

    sucess_event_count = 0
    fail_event_count = 0
    empty_marklogic_data_partnumbers = []

    ## =================================================
    ## DOWNLOAD DATA FROM DENODO
    ## =================================================

    inventory_dicts = []
    loop_break = False
    ###unique_part_numbers = unique_part_numbers[:500]
    if unique_part_numbers:
        for i in range(0, len(unique_part_numbers), batch_size):
            batch = unique_part_numbers[i:i + batch_size]
            ## remove partnumber length < 4
            batch_partnumbers = [item for item in batch if (item and len(item) > 4) ]
            if batch_partnumbers:
                try:
                    LOGGER.info(f"MCP tool call to download data from MarkLogic for Batch: {i // batch_size + 1}")
                    batch_response = await denodo_mcp.extract_data_from_part_numbers(batch_partnumbers)
                    if batch_response:
                        inventory_dicts.extend(batch_response.get("data", []))
                except Exception as ex:
                    LOGGER.exception(f"Failed to fetch MarkLogic data for batch {i // batch_size + 1}: {ex} \n", exc_info=True)

            if not inventory_dicts and batch_partnumbers:
                LOGGER.info("No MarkLogic data found Tool/API is down")

    LOGGER.info(f"Count of Parts information data downloaded from Marklogic = {len(inventory_dicts)}")
    
    ## creating dictionary with partnumber as key and its data from denodo as value
    dict_mapping = {item["inputpartnumber"]: item for item in inventory_dicts if item.get("inputpartnumber")}
    LOGGER.info(f"----------------{len(dict_mapping)=}")


    ## =================================================
    ## Uploading lineitems with inventory data in response Queue
    ## =================================================
    LOGGER.info(f"Uploading lineitems with marklogic data in response queue : {SERVICEBUS_RESPONSE_QUEUE_NAME}")

    azure_default_credential = DefaultAzureCredential()
    async with azure_default_credential:

        async with ServiceBusClient(fully_qualified_namespace=SERVICEBUS_NAMESPACE,credential=azure_default_credential,
            transport_type=TransportType.AmqpOverWebsocket
        ) as client:

            async with client.get_queue_sender(queue_name=(SERVICEBUS_RESPONSE_QUEUE_NAME.strip())) as response_queue_sender:

                ## PROCESS ACTIVE + DEAD LETTER MESSAGES

                for message_info in (request_queue_received_messages):

                    msg = message_info["message"]
                    receiver = message_info["receiver"]
                    source = message_info["source"]

                    part_num = ""
                    try:
                        line_item = json.loads(b"".join(msg.body).decode("utf-8"))
                        part_num = line_item.get("partnumber", "")
                        line_item['marklogic_data'] = {}
                        line_item['material_id'] = str(uuid.uuid4())  #random.randint(1000000, 9999999)
            
                        ## INVALID PART NUMBER
                        part_number_invalid = False
                        try:
                            part_num_int = int(part_num)
                            if len(str(part_num_int)) <=4:
                                part_number_invalid = True

                        except:
                            pass

                        if not part_num or len(part_num)<=4 or part_number_invalid:
                            await response_queue_sender.send_messages(
                                ServiceBusMessage(
                                    json.dumps(line_item),
                                    content_type=(
                                        "application/json"
                                    )
                                )
                            )
                            
                            try:
                                await receiver.complete_message(msg)
                            except Exception:
                                LOGGER.exception(f"Failed to mark complete message Partnumber={part_num}")
                            
                            sucess_event_count += 1

                            LOGGER.info(f"Invalid Part Number:{part_num};Message completed. Source={source} Queue")
                            continue

                        # FIND DENODO DATA
                        inventory_data = dict_mapping.get(part_num,{})

                        ## If Partnumber is valid and no data from denodo, keep line item in queue
                        if part_num not in dict_mapping or not inventory_data:
                            fail_event_count += 1
                            empty_marklogic_data_partnumbers.append(part_num)
                            LOGGER.info(f"For Partnumber = {part_num}, Source={source}, No information collected from MarkLogic, Moving line item to Failed Status")

                            
                            try:
                                await receiver.abandon_message(msg)
                            except Exception:
                                LOGGER.exception(f"Failed to abandon message Partnumber={part_num}")

                            continue
                        

                        ## If Partnumber is valid and data came from denodo, send lineitem with data in Response Queue
                        ## ADD DENODO DATA
                        line_item['marklogic_data'] = inventory_data

                        ## SEND TO RESPONSE QUEUE
                        await response_queue_sender.send_messages(
                            ServiceBusMessage(
                                json.dumps(line_item),
                                content_type="application/json"
                            ))
                        try:
                            await receiver.complete_message(msg)
                        except Exception:
                            LOGGER.exception(f"Failed to mark complete message Partnumber={part_num}")
                        sucess_event_count += 1

                    except Exception as ex:
                        fail_event_count += 1
                        LOGGER.error(f"Failed in sending lineitem to Response Queue; Partnumber={part_num}; Source={source} Queue; Error={ex}",exc_info=True)
                        try:
                            await receiver.abandon_message(msg)
                        except Exception:
                            LOGGER.exception(f"Failed to abandon message Partnumber={part_num}")
                    

    return (sucess_event_count, fail_event_count, empty_marklogic_data_partnumbers)


async def invoke_inventory_data_download_from_Denodo_MCP(batch_size = 50):

    """
        Download inventory data from Denodo MCP for request queue messages.

        Reads messages from active and dead-letter request queues,
        retrieves inventory information, enriches line items with
        inventory data and material IDs, and sends them to the
        response queue.

        Messages without inventory data are abandoned for retry.

        Args:
            batch_size (int):
                Number of messages processed per batch.

        Returns:
            tuple:
                all_sucess_event_count (int):
                    Total successfully processed messages.

                all_fail_event_count (int):
                    Total failed messages.

                all_empty_marklogic_data_partnumbers (list):
                    Part numbers for which inventory data was unavailable.
    """

    LOGGER.info(f"Downloading inventory data from Denodo MCP by the parts numbers psesent in  request queue {SERVICEBUS_REQUEST_QUEUE_NAME}")
    
    # audit = AuditCollector(session_id=executor_context.SESSION_ID)
    # audit.add(
    #     agent="InventoryAgent",
    #     user_query_request=f"MCP data download",
    #     status="Started",
    #     timestamp_start = datetime.now(UTC)
    # )

    all_sucess_event_count = 0
    all_fail_event_count = 0
    all_empty_marklogic_data_partnumbers = []
    try:
        azure_default_credential = DefaultAzureCredential()
        async with azure_default_credential:
            async with ServiceBusClient(fully_qualified_namespace=SERVICEBUS_NAMESPACE,credential=azure_default_credential,
                transport_type=TransportType.AmqpOverWebsocket
            ) as client:

                ## ACTIVE QUEUE RECEIVER
                async with client.get_queue_receiver(
                    queue_name=SERVICEBUS_REQUEST_QUEUE_NAME
                ) as active_receiver:

                    ## DEAD LETTER QUEUE RECEIVER
                    async with client.get_queue_receiver(
                        queue_name=SERVICEBUS_REQUEST_QUEUE_NAME,
                        sub_queue=ServiceBusSubQueue.DEAD_LETTER
                    ) as dead_letter_receiver:

                        lock_renewer = AutoLockRenewer()

                        try:
                            # Store: below json in request_queue_received_messages
                            # {
                            #     "message": msg,
                            #     "receiver": receiver,
                            #     "source": "ACTIVE" / "DEAD_LETTER"
                            # }


                            ## READ ACTIVE QUEUE ----------------------
                            LOGGER.info(f"\n\n--------------------------Reading active messages from {SERVICEBUS_REQUEST_QUEUE_NAME}")

                            loop_break_1 = False

                            while True:
                                messages = await active_receiver.receive_messages(max_message_count= batch_size,max_wait_time=5)
                                all_part_numbers = []
                                request_queue_received_messages = []
                                if not messages or loop_break_1:
                                    break
                                
                                if  len(messages) < batch_size:
                                    loop_break_1 = True

                                for msg in messages:
                                    lock_renewer.register(active_receiver,msg,max_lock_renewal_duration=1200)

                                    request_queue_received_messages.append(
                                        {
                                            "message": msg,
                                            "receiver": active_receiver,
                                            "source": "ACTIVE"
                                        })

                                    line_item = json.loads(b"".join(msg.body).decode("utf-8"))
                                    partnumber = line_item.get("partnumber","")
                                    if partnumber and isinstance(partnumber, str):
                                        all_part_numbers.append(partnumber)
                                LOGGER.info(f"Sending all parts number for a batch to mcp tool from active queue")
                                sucess_event_count, fail_event_count, empty_marklogic_data_partnumbers = await mcp_data_downloader_from_servicebus(all_part_numbers,request_queue_received_messages,batch_size = batch_size)

                                all_sucess_event_count = all_sucess_event_count + sucess_event_count
                                all_fail_event_count = all_fail_event_count + fail_event_count
                                all_empty_marklogic_data_partnumbers.extend(empty_marklogic_data_partnumbers)


                            LOGGER.info(f"Inventory data download completed from Active Queue")
                            ## READ DEAD LETTER QUEUE -------------------------
                            LOGGER.info(f"-------Reading dead-letter messages from {SERVICEBUS_REQUEST_QUEUE_NAME}")


                            loop_break_3 = False
                            while True:
                                messages = (
                                    await dead_letter_receiver.receive_messages(max_message_count= batch_size ,max_wait_time=5))

                                all_part_numbers = []
                                request_queue_received_messages = []

                                if not messages or loop_break_3:
                                    break
                                
                                if  len(messages) < batch_size:
                                    loop_break_3 = True

                                for msg in messages:
                                    lock_renewer.register(dead_letter_receiver,msg,max_lock_renewal_duration=1200)

                                    request_queue_received_messages.append(
                                        {
                                            "message": msg,
                                            "receiver": dead_letter_receiver,
                                            "source": "DEAD_LETTER"
                                        })

                                    line_item = json.loads(b"".join(msg.body).decode("utf-8"))
                                    partnumber = line_item.get("partnumber","")
                                    if partnumber and isinstance(partnumber, str):
                                        all_part_numbers.append(partnumber)

                                sucess_event_count, fail_event_count, empty_marklogic_data_partnumbers = await mcp_data_downloader_from_servicebus(all_part_numbers,request_queue_received_messages,batch_size = 50)

                                all_sucess_event_count = all_sucess_event_count + sucess_event_count
                                all_fail_event_count = all_fail_event_count + fail_event_count
                                all_empty_marklogic_data_partnumbers.extend(empty_marklogic_data_partnumbers)

                            LOGGER.info(f"Inventory data download completed from dead-letter Queue")

                        except Exception as ex:
                            LOGGER.error(f"Error while processing request queue {SERVICEBUS_REQUEST_QUEUE_NAME}: {ex}",exc_info=True)

                        finally:
                            await lock_renewer.close()


    except Exception as ex:
        LOGGER.error(f"Error while downloading MarkLogic Data from Srevice Bus Queue {SERVICEBUS_REQUEST_QUEUE_NAME}: {ex}",exc_info=True)  
    # audit.add(
    # agent="InventoryAgent",
    # user_query_request=f"MCP data download completed",
    # status="completed",
    # timestamp_end=datetime.now(UTC)
    # )

    # audit_table.bulk_insert(audit.get_records())
    # audit.clear()

    return (
        all_sucess_event_count,
        all_fail_event_count,
        all_empty_marklogic_data_partnumbers
    )



async def test1():
    all_messages = []
    azure_default_credential = DefaultAzureCredential()
    # mail_id='a90d306f-668d-4f18-8123-767dd7aa6431abc'
    # last_enquiry_status = Enquiry_agent.get_enquiry_status(mail_id)
    # print(f"{last_enquiry_status=}")
    async with azure_default_credential:
        async with ServiceBusClient(fully_qualified_namespace=SERVICEBUS_NAMESPACE,credential=azure_default_credential,transport_type=TransportType.AmqpOverWebsocket) as client:

            #async with client.get_queue_receiver(queue_name='inventory-response-queue',sub_queue=ServiceBusSubQueue.DEAD_LETTER) as receiver_1:

            async with client.get_queue_receiver(queue_name='inventory-response-queue') as receiver_1:
                while True:
                    messages = await receiver_1.receive_messages(max_message_count=50,max_wait_time=5)
                    if not messages:
                        break
                    print(f"\n----------------------------------------{len(messages) = }")
                    for j,msg in enumerate(messages,1):

                        # Auto renew lock for up to 10 minutes
                        line_item = json.loads(b"".join(msg.body).decode("utf-8"))
                        #print(f"{line_item.get("Mail_id","") = }")
                        #print(line_item)
                        #all_messages.append(line_item)
                        await receiver_1.complete_message(msg)


if __name__ == "__main__":
    asyncio.run(test1())












 