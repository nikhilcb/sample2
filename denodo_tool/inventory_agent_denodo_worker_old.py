"""
Inventory Agent Worker.

This module manages the end-to-end inventory data processing workflow between
Azure Service Bus, Denodo MCP, and the application database.

The worker performs the following operations:
    - Reads inventory line-item messages from the active and dead-letter request queues in Azure Service Bus.
    - Extracts part numbers from the received line items.
    - Processes part numbers in batches and retrieves the corresponding inventory information from Denodo MCP.
    - Enriches each line item with the inventory data returned by Denodo and assigns a unique material ID.
    - Sends successfully enriched line items to the response queue.
    - Handles messages for which Denodo inventory data is unavailable by abandoning them for retry in next run.
    - Reads enriched line items from the active and dead-letter response queues.
    - Inserts the inventory information into the appropriate database tables.
    - Updates enquiry and enquiry line-item processing statuses based on database processing results.
    - Uses automatic message-lock renewal for long-running Service Bus operations.
    - Tracks and logs successful, failed, duplicate, and partially processed events throughout the workflow.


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



# load_dotenv()
# SERVICEBUS_CONNECTION_STR = os.getenv("SERVICEBUS_CONNECTION_STR")
# SERVICEBUS_REQUEST_QUEUE_NAME = os.getenv("SERVICEBUS_REQUEST_QUEUE_NAME")
# SERVICEBUS_RESPONSE_QUEUE_NAME = os.getenv("SERVICEBUS_RESPONSE_QUEUE_NAME")
# SERVICEBUS_NAMESPACE= os.getenv("SERVICEBUS_NAMESPACE")

# db_config = {
#     "host":  os.getenv("HOST"),
#     "database": os.getenv("DBNAME"),
#     "user": os.getenv("USER"),
#     "password": os.getenv("PASSWORD"),
#     "port": os.getenv("PORT"),
#     "sslmode": "require",
#     "connect_timeout": 5
# }



from service.kv_service import LoadSecrets
config = LoadSecrets.load()
SERVICEBUS_CONNECTION_STR = config["SERVICEBUS_CONNECTION_STR"]
SERVICEBUS_REQUEST_QUEUE_NAME = config["SERVICEBUS_REQUEST_QUEUE_NAME"]
SERVICEBUS_RESPONSE_QUEUE_NAME = config["SERVICEBUS_RESPONSE_QUEUE_NAME"]
SERVICEBUS_NAMESPACE= config["SERVICEBUS_NAMESPACE"]

# SERVICEBUS_REQUEST_QUEUE_NAME = 'inventory-request-queue-2'
# SERVICEBUS_RESPONSE_QUEUE_NAME = 'inventory-response-queue-2'


db_config = {
    "host":  config["HOST"],
    "database": config["DBNAME"],
    "user": config["USER"],
    "password": config["PASSWORD"],
    "port": config["PORT"],
    "sslmode": "require",
    "connect_timeout": 5
}

LOGGER = logging.getLogger(__name__)


azure_default_credential = DefaultAzureCredential()

from datamodels.data_models import EnquiryAgent
Enquiry_agent = EnquiryAgent(db_config)



async def process_queue_messages(receiver, queue_type="ACTIVE"):

    """
    Process messages from an Azure Service Bus response queue and insert inventory data into the database Tables.
    Update enquiry status in Enquiry Table.


    Each message is parsed to retrieve the part number, mail ID, and
    MarkLogic inventory data. The inventory data is inserted into the
    appropriate database tables, and successfully processed messages are
    completed in the Service Bus queue.

    After processing the messages, the overall enquiry status is updated
    based on the processing status of its associated line items.

    Args:
        receiver: Azure Service Bus queue receiver used to receive and
            settle messages.
        queue_type (str, optional): Type of queue being processed, such as
            "ACTIVE" or "DEAD_LETTER". Defaults to "ACTIVE".

    Returns:
        tuple: A tuple containing:
            - success_event_count (int): Number of successfully processed messages.
            - fail_event_count (int): Number of messages that failed processing.
            - all_failed_events (list): Line-item data for messages that failed.

    """



    LOGGER.info(f"Processing {queue_type} messages")

    success_event_count = 0
    fail_event_count = 0
    all_failed_events = []

    lock_renewer = AutoLockRenewer()

    try:
        while True:
            messages = await receiver.receive_messages(max_message_count=20,max_wait_time=5)
            if not messages:
                break

            mail_id_mapped_line_items_dict = {}
            seen_mail_id = []

            for j, msg in enumerate(messages):
                LOGGER.info(f"Processing {queue_type}; message = {j + 1}/{len(messages)}")

                part_num = ""
                mail_id = ""
                try:
                    # Recommended if processing may take longer
                    lock_renewer.register(receiver,msg,max_lock_renewal_duration=300)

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
                        LOGGER.warning(f"For Partnumber = {part_num} No information collected from Denodo Tool, Moving line item to Sucess Status")
                        await receiver.complete_message(msg)
                        success_event_count += 1
                        continue

                    # -----------------------------------------
                    # Insert into DB
                    # -----------------------------------------
                    db_inserting_status,enquiry_line_item_status = await insert_marklogic_data_to_db_for_one_partunmber(inventory_data,line_item)
                    #print(f"\n------------------- {db_inserting_status=}")
                    mail_id_mapped_line_items_dict[mail_id].append(enquiry_line_item_status)
                    if db_inserting_status == "Sucess":
                        await receiver.complete_message(msg)
                        success_event_count += 1
                        LOGGER.info(f"For Partnumber = {part_num} All Data inserted in DB for all Tables")

                    else:
                        fail_event_count += 1
                        all_failed_events.append(line_item)
                        LOGGER.warning(f"For Partnumber = {part_num} Failed Data insertion in DB, Moving line item to Failed Status")

                except Exception as ex:

                    fail_event_count += 1
                    LOGGER.error(f"For Partnumber = {part_num} ;Error for Data insertion in DB: {ex}",exc_info=True)

            # -----------------------------------------
            # Update enquiry status
            # -----------------------------------------

            for mail_id, statuses in mail_id_mapped_line_items_dict.items():

                if statuses and mail_id:

                    if all(s == "Processed" for s in statuses):
                        enquiry_status = "Processed"

                    elif any(s == "Processed" for s in statuses):
                        enquiry_status = "Partially Processed"

                    elif all(s == "TC" for s in statuses):
                        enquiry_status = "TC"

                    else:
                        enquiry_status = "Exception"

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


async def insert_data_in_db_tables():

    """
    Process inventory messages from the response queue and insert their data into the database.

    Messages are processed from both the active queue and the dead-letter
    queue. Each message is passed to `process_queue_messages()` for database
    insertion and enquiry status updates.

    Success and failure counts from both queues are aggregated and returned.

    Returns:
            - total_success_count (int): Total number of successfully processed messages.
            - total_fail_count (int): Total number of messages that failed processing.
    """

    LOGGER.info(f"-------- Inserting Data to DB Tables from response queue ={SERVICEBUS_RESPONSE_QUEUE_NAME} ----------")

    total_success_count = 0
    total_fail_count = 0
    all_failed_events = []
    try:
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
                        await process_queue_messages(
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
                        await process_queue_messages(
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


async def download_inventory_data_from_Denodo_MCP():

    """
    Download inventory data from Denodo MCP and send the line items with inventory data to the response Service Bus queue.

    Messages are read from both the active and dead-letter request queues.
    Part numbers are collected and sent to Denodo MCP in batches to retrieve the corresponding inventory information.

    Each line item is enriched with the retrieved inventory data and a
    unique material ID before being sent to the response queue.

    Messages successfully enriched and sent to the response queue are
    completed in the source queue. Messages for valid part numbers where
    no inventory data is returned are abandoned so that they can be retried
    according to the Service Bus queue configuration.

    Returns:
        tuple: A tuple containing:
            - sucess_event_count (int): Number of messages successfully processed and sent to the response queue.
            - fail_event_count (int): Number of messages that could not be successfully processed.
            - empty_marklogic_data_partnumbers (list): Part numbers for which no inventory data was returned by Denodo MCP.
    """

    LOGGER.info(f"Downloading inventory data from Denodo MCP from request queue {SERVICEBUS_REQUEST_QUEUE_NAME}")

    sucess_event_count = 0
    fail_event_count = 0
    empty_marklogic_data_partnumbers = []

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
                        all_part_numbers = []
                        request_queue_received_messages = []

                        # Store: below json in request_queue_received_messages
                        # {
                        #     "message": msg,
                        #     "receiver": receiver,
                        #     "source": "ACTIVE" / "DEAD_LETTER"
                        # }


                        ## READ ACTIVE QUEUE ----------------------
                        LOGGER.info(f"Reading active messages from {SERVICEBUS_REQUEST_QUEUE_NAME}")

                        while True:
                            messages = await active_receiver.receive_messages(max_message_count=50,max_wait_time=5)
                            if not messages:
                                break

                            for msg in messages:
                                lock_renewer.register(active_receiver,msg,max_lock_renewal_duration=600)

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

                        ## READ DEAD LETTER QUEUE -------------------------
                        LOGGER.info(f"Reading dead-letter messages from {SERVICEBUS_REQUEST_QUEUE_NAME}")

                        while True:
                            messages = (
                                await dead_letter_receiver.receive_messages(max_message_count=50,max_wait_time=5))

                            if not messages:
                                break
                            for msg in messages:
                                lock_renewer.register(dead_letter_receiver,msg,max_lock_renewal_duration=600)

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
                            f"Duplicate count = {duplicate_count}"
                        )

                        ## =================================================
                        ## DOWNLOAD DATA FROM DENODO
                        ## =================================================

                        inventory_dicts = []
                        ###unique_part_numbers = unique_part_numbers[:500]
                        if unique_part_numbers:
                            batch_size = 50
                            for i in range(0, len(unique_part_numbers), batch_size):
                                batch = unique_part_numbers[i:i + batch_size]
                                ## remove partnumber length < 4
                                batch = [item for item in batch if (item and len(item) > 4) ]
                                print(f"\n\n---------------------{batch=}")
                                try:
                                    batch_response = await denodo_mcp.extract_data_from_part_numbers(batch)
                                    if batch_response:
                                        inventory_dicts.extend(batch_response.get("data", []))
                                except Exception as ex:
                                    LOGGER.exception(f"Failed to fetch MarkLogic data for batch {i // batch_size + 1}: {ex} \n", exc_info=True)

                        if not inventory_dicts and unique_count:
                            LOGGER.info("No MarkLogic data found Tool/API is down")

                        LOGGER.info(f"Count of Parts information data downloaded from Denodo = {len(inventory_dicts)}")
                        
                        ## creating dictionary with partnumber as key and its data from denodo as value
                        dict_mapping = {item["inputpartnumber"]: item for item in inventory_dicts if item.get("inputpartnumber")}
                        LOGGER.info(f"----------------{len(dict_mapping)=}")


                        ## =================================================
                        ## Uploading lineitems with inventory data in response Queue
                        ## =================================================
                        LOGGER.info(f"Uploading lineitems with marklogic data in response queue : {SERVICEBUS_RESPONSE_QUEUE_NAME}")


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
                                    if not part_num:
                                        await response_queue_sender.send_messages(
                                            ServiceBusMessage(
                                                json.dumps(line_item),
                                                content_type=(
                                                    "application/json"
                                                )
                                            )
                                        )

                                        await receiver.complete_message(msg)
                                        sucess_event_count += 1

                                        LOGGER.info(f"Invalid Part Number {part_num};Message completed. Source={source}")
                                        continue

                                    # FIND DENODO DATA
                                    inventory_data = dict_mapping.get(part_num,{})

                                    ## If Partnumber is valid and no data from denodo, keep line item in queue
                                    if part_num not in dict_mapping or not inventory_data:
                                        fail_event_count += 1
                                        empty_marklogic_data_partnumbers.append(part_num)
                                        LOGGER.info(f"For Partnumber = {part_num}, Source={source}, No information collected from Denodo Tool, Moving line item to Failed Status")

                                        await receiver.abandon_message(msg)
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
                                    await receiver.complete_message(msg)
                                    sucess_event_count += 1

                                except Exception as ex:
                                    fail_event_count += 1
                                    LOGGER.error(f"Failed in sending lineitem to Response Queue; Partnumber={part_num}; Source={source}; Error={ex}",exc_info=True)
                                    try:
                                        await receiver.abandon_message(msg)
                                    except Exception:
                                        LOGGER.exception(f"Failed to abandon messagen Partnumber={part_num}")

                    except Exception as ex:
                        LOGGER.error(f"Error while processing request queue {SERVICEBUS_REQUEST_QUEUE_NAME}: {ex}",exc_info=True)

                    finally:
                        await lock_renewer.close()

                    LOGGER.info(f"Processed  {len(request_queue_received_messages)} lineitems from Active + Dead Letter queue")


    return (
        sucess_event_count,
        fail_event_count,
        empty_marklogic_data_partnumbers
    )


async def test1():
    all_messages = []
    async with azure_default_credential:
        async with ServiceBusClient(fully_qualified_namespace=SERVICEBUS_NAMESPACE,credential=azure_default_credential,transport_type=TransportType.AmqpOverWebsocket) as client:

            #async with client.get_queue_receiver(queue_name='inventory-request-queue',sub_queue=ServiceBusSubQueue.DEAD_LETTER) as receiver_1:

            async with client.get_queue_receiver(queue_name='inventory-request-queue') as receiver_1:
                while True:
                    messages = await receiver_1.receive_messages(max_message_count=20,max_wait_time=5)
                    if not messages:
                        break
                    print(f"\n----------------------------------------{len(messages) = }")
                    for j,msg in enumerate(messages,1):

                        # Auto renew lock for up to 10 minutes
                        line_item = json.loads(b"".join(msg.body).decode("utf-8"))
                        #print(f"{line_item = }")
        
                        #all_messages.append(line_item)
                        ##await receiver_1.complete_message(msg)


    # print(f"{all_messages = }")
    # print(len(all_messages))

    # ###Save
    # with open("local_files/request_queue_2082_13_08.pkl", "wb") as f:
    #     pickle.dump(all_messages, f)

    # print("Pickle saved")

    # batch_size = 100
    # for i in range(0, len(all_messages), batch_size):
    #     batch = all_messages[i:i + batch_size]

    #     mq_service_bus = ServiceBusQueueManager(namespace=SERVICEBUS_NAMESPACE)
    #     send_response =  await mq_service_bus.send_list_to_queue("test-queue",batch)
    #     print(f"{send_response = }")
    #     await mq_service_bus.close() 

   
if __name__ == "__main__":
    asyncio.run(test1())












 