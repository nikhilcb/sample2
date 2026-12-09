

from azure.servicebus import ServiceBusMessage, TransportType
from azure.servicebus.aio import ServiceBusClient
from azure.identity.aio import DefaultAzureCredential
from azure.servicebus import TransportType
import asyncio
from typing import List, Dict
from typing import Optional
import json
import logging

# from dotenv import load_dotenv
# load_dotenv()

LOGGER = logging.getLogger(__name__)


class ServiceBusQueueManager:
    def __init__(self, namespace: str):
        self.namespace = namespace
        self.credential = DefaultAzureCredential()

    def _get_client(self) -> ServiceBusClient:
        return ServiceBusClient(
            fully_qualified_namespace=self.namespace,
            credential=self.credential,
            transport_type=TransportType.AmqpOverWebsocket
        )

    async def close(self):
        await self.credential.close()



    async def send_list_to_queue(self,queue_name,data_list: List[Dict]) :

        try:
            if(data_list == '' or data_list is None):
                    LOGGER.error("Error: Message content is missing","Error: Message content is missing","Error: Message content is missing")
                    return False
            
            message_body = json.dumps(data_list)

            async with self._get_client() as client:
                sender = client.get_queue_sender(queue_name= queue_name.strip())

                # async with sender:
                #         await sender.send_messages(ServiceBusMessage(message_body,content_type="application/json"))

                async with sender:
                    messages = [ServiceBusMessage(json.dumps(item),content_type="application/json")for item in data_list]

                    await sender.send_messages(messages)

                LOGGER.info(f"{len(data_list)} line items sent to Servicebus queue = {queue_name}")

                return True

        except Exception as e:
            #logger.error(f"Failed to send message: {str(e)}")
            LOGGER.error("Error sending message to queue", exc_info=True)
            LOGGER.error("MessageSendFailed","MessageSendFailed","MessageSendFailed", { "queue": queue_name.strip(), "error": str(e)})
            return False
        finally:
            if sender:
                await sender.close()
            if client: 
                await client.close()


    
    # --------------------------------------------------
    # READ ONE MESSAGE AS LIST[DICT]
    # --------------------------------------------------
    async def read_list(self,queue_name,complete_after_read: bool = True) -> Optional[List[Dict]]:

        async with self._get_client() as client:
            receiver = client.get_queue_receiver(queue_name= queue_name)

            async with receiver:
                messages = await receiver.receive_messages(
                    max_message_count=3,
                    max_wait_time=3
                )

                if not messages:
                    return None

                #print(f"-------------------{(messages)=}")
                for msg in messages:
                    #msg = messages[0]

                    body = b"".join(msg.body).decode("utf-8")

                    data = json.loads(body)

                    if complete_after_read:
                        await receiver.complete_message(msg)

                return data



