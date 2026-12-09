"""
Download Inventory data using Denodo MCP tools for a list of part numbers.

The workflow follows these main steps:

    1. Receive a list of part numbers.
    2. Create a Denodo processing job for input part numbers and obtain a job ID.
    3. Wait for Denodo to prepare the requested inventory data.
    4. Monitor the processing job until it is completed or partially completed.
    5. Retrieve the prepared inventory information using the generated job ID.
    6. Return the retrieved inventory data to the calling application.

Author: Balaram Mallah

Last Updated: 27 September 2026

"""

import os
import json
import time
from dotenv import load_dotenv
import logging

import httpx
from mcp.client.session import ClientSession    
from mcp.client.streamable_http import streamable_http_client
import asyncio


from service.kv_service import LoadSecrets
config = LoadSecrets.load()

DENODO_MCP_ENDPOINT = config["DENODO_MCP_ENDPOINT"]
DENODO_AI_GATEWAY_API_KEY = config["DENODO_AI_GATEWAY_API_KEY"] 
DENODO_TOOL_NAME = config["DENODO_TOOL_NAME"]


logging.basicConfig(level=logging.INFO,format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",force = True)
logging.getLogger("azure").setLevel(logging.WARNING)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("azure.servicebus").setLevel(logging.WARNING)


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

# logging.getLogger("azure").setLevel(logging.WARNING)
# logging.getLogger("httpx").setLevel(logging.WARNING)
# logging.getLogger("azure.servicebus").setLevel(logging.WARNING)

LOGGER = logging.getLogger(__name__)


async def check_denodo_mcp_server_availability(tool_name=DENODO_TOOL_NAME,max_retries=3,retry_delay=20):
    """
        Check whether the Denodo MCP server and required VQL query tool are available.

        Args:
            tool_name: Tool name to validate.
            max_retries: Total number of attempts.
            retry_delay: Delay between retries in seconds.

        Returns:
            bool: True if MCP server is reachable and the specified tool exists.
    """

    for attempt in range(1, max_retries + 1):

        LOGGER.info(
            "Checking Lite LLM connection availability. Attempt %s/%s",
            attempt,
            max_retries,
        )

        server_availability = False
        all_tools_name = []

        try:

            async with httpx.AsyncClient(
                timeout=httpx.Timeout(None),
                headers={
                    "Authorization": (
                        f"Bearer {DENODO_AI_GATEWAY_API_KEY}"
                    ),
                    "Content-Type": "application/json",
                },
            ) as http_client:

                LOGGER.info(
                    "Connecting to LiteLLM endpoint: %s",
                    DENODO_MCP_ENDPOINT,
                )

                async with streamable_http_client(
                    DENODO_MCP_ENDPOINT,
                    http_client=http_client,
                    max_sse_event_size=200 * 1024 * 1024,  # 200 MB
                ) as (read_stream, write_stream):

                    LOGGER.info("LiteLLM connection established with AIGateway")

                    async with ClientSession(
                        read_stream,
                        write_stream,
                    ) as server_session:

                        LOGGER.info("Initializing MCP session")

                        await server_session.initialize()

                        LOGGER.info(
                            "MCP session initialized successfully"
                        )

                        LOGGER.info(
                            "Fetching available tools from MCP server"
                        )

                        tools = await server_session.list_tools()

                        for tool in tools.tools:
                            print(tool.name)
                            all_tools_name.append(tool.name)

            LOGGER.info(
                "Total Tools Found: %s",
                len(all_tools_name),
            )

            LOGGER.info(
                "Available Tools: %s",
                all_tools_name,
            )

            if tool_name in all_tools_name:
                LOGGER.info(
                    "Required tool '%s' found. MCP Server is available.",
                    tool_name,
                )
                return True

            LOGGER.warning(
                "Required tool '%s' not found.",
                tool_name,
            )

        except httpx.ReadTimeout:
            LOGGER.error(
                "Read timeout while connecting to Denodo MCP server",
                exc_info=True,
            )

        except Exception as ex:
            LOGGER.error(
                "Denodo MCP server availability check failed. Error: %s",
                str(ex),
                exc_info=True,
            )

        if attempt < max_retries:
            LOGGER.warning(
                "MCP server unavailable. Retrying after %s seconds...",
                retry_delay,
            )
            await asyncio.sleep(retry_delay)

    LOGGER.error(
        "Denodo MCP server unavailable after %s attempts.",
        max_retries,
    )

    return False

async def get_parts_data(server_session,tool_name,processing_job_id,totalparts_count, max_retries=3):

    """
        Retrieve inventory data for all part numbers associated with a Denodo processing job.

        Calls the Denodo MCP VQL query tool using the provided processing job ID
        and expected part count. If the returned data does not contain all
        expected parts, the request is retried up to the configured maximum
        number of attempts.

        Args:
            server_session: Initialized MCP client session used to call the Denodo MCP tool.
            processing_job_id (str): Denodo processing job ID associated with the requested part numbers.
            totalparts_count (int or str): Expected total number of parts for the processing job.
            max_retries (int, optional): Maximum number of attempts to retrieve all inventory data. Defaults to 3.

        Returns:
            dict: Inventory data returned by Denodo. The dictionary may contain
            complete, partial, or empty data depending on the processing result.

    """

    for attempt in range(1, max_retries + 1):
        LOGGER.info(f"Attempt {attempt} of {max_retries} for downloading data from Mark Logic")

        get_query =f"""
            SELECT *
            FROM "engineering"."uv_ml_partinformation_get_data"
            WHERE "inputjobid" = '{processing_job_id}'
            AND "pagesise" = '{totalparts_count}'
            """

        tool_response = await server_session.call_tool(tool_name,
                                {
                            "vql_query": get_query
                                })

        #tool_response = await download_data_from_mcp(get_query)

        final_data = {}
        structured_content = {}
        if tool_response and tool_response.structured_content:
            structured_content = tool_response.structured_content
            if structured_content : 
                final_data = structured_content.get('data',{})
        
        all_parts_data = {}
        recived_parts_count = 0
        recived_parts_count =0
        if final_data and isinstance(final_data[0],dict):
            all_parts_data = final_data[0]
            recived_parts_count_2 = all_parts_data.get('length',0)
            recived_parts_count = len(all_parts_data.get('data',[]))


        # Check if data exists
        if all_parts_data and float(recived_parts_count) ==float(totalparts_count):
            LOGGER.info(f" All partnumbers Inventory Data downloaded from Mark Logic on attempt {attempt} Received count = {recived_parts_count}/{totalparts_count} ")
            return all_parts_data
        if attempt < max_retries:
                LOGGER.info(f"Not all Inventory Data returned from Mark Logic. Received count = {recived_parts_count}/{totalparts_count} Waiting 30 seconds before retry...")
                await asyncio.sleep(30)
    if not all_parts_data:
        LOGGER.warning(f"No Inventory Data downloaded from Mark Logic")
        return all_parts_data 

    LOGGER.warning(f"Partial Data downloaded from Mark Logic, Received count = {recived_parts_count}/{totalparts_count} ")
    return all_parts_data 
    

async def create_jobid_for_parts(server_session,tool_name, part_numbers):

    """
        Create a Denodo processing job for the provided part numbers.

        Converts the list of part numbers into the format required by the Denodo
        VQL view and calls the Denodo MCP tool to create a processing job.

        Args:
            server_session: Initialized MCP client session used to call the Denodo MCP tool.
            part_numbers (list[str]): List of part numbers for which inventory data needs to be retrieved.

        Returns:
            - processing_job_id (str): Job ID generated by Denodo.
            - totalparts_count (str): Total number of parts associated with the generated job.

    """



    input_part_numbers = ",".join(f'"{part_no}"' for part_no in part_numbers)
    chunk_size = '3'
    post_query = f"""
    SELECT *
    FROM "engineering"."uv_ml_partinformation_get_jobid"
    WHERE "input_chunk_size" = '{chunk_size}'
    AND "input_part_numbers" = '{input_part_numbers}'
    """

    post_result = await server_session.call_tool(tool_name,
                            {
                                "vql_query": post_query
                            })

    #print(f"\n\n---------------------{post_result=}")

    post_data_output = post_result.structured_content['data']

    processing_job_id = ""
    totalparts_count = 0

    if post_data_output and isinstance(post_data_output[0],dict):
        processing_job_id = str(post_data_output[0].get('jobid',""))
        totalparts_count = str(post_data_output[0].get('totalparts',0))

    LOGGER.info(f"Mark Logic post API call for creating Job ID: {processing_job_id=} ; {totalparts_count= } ")
    return processing_job_id,totalparts_count


async def get_data_preparation_status(server_session,tool_name,processing_job_id,totalparts_count):

    """
        Monitor the data preparation status of a processing job, to check if data is ready for downloading at Marklogic side.

        Periodically calls the Denodo MCP status view using the processing job ID.
        The status is checked until the job reaches 'succeeded' or 'partial', or
        until the maximum retry duration is reached.

        The status is checked every 30 seconds for up to approximately 10 minutes.

        Args:
            server_session: Initialized MCP client session used to call the Denodo MCP tool.

            processing_job_id (str): Denodo processing job ID whose status needs to be monitored.

            totalparts_count (int or str): Total number of parts associated with the processing job.

        Returns:
            str: Latest processing status returned by Denodo, such as 'succeeded', 'partial', or another status returned by the service.

    """


    totalparts_count = int(totalparts_count)
    #max_retries = max(int(totalparts_count / 10), 200)

    retry_interval = 30 # seconds
    max_retries = (10 * 60) // retry_interval # 20 attempts

    if int(totalparts_count) <=5:
        max_retries = 10

    for attempt in range(1, max_retries + 1):

        LOGGER.info(f"Mark Logic get api call Attempt {attempt} of {max_retries} for get_data_preparation_status")
        
        status_query =f"""
            SELECT *
            FROM "engineering"."uv_ml_partinformation_get_status"
            WHERE "inputjobid" = '{processing_job_id}'
            """

        tool_response = await server_session.call_tool(tool_name,
                                {
                            "vql_query": status_query
                                })

        #print(f"\n\n---------------------{tool_response=}")

        #tool_data = json.loads(tool_response.content[0].text)
        #final_data = format_tool_response_to_json(tool_response)
        final_data = tool_response.structured_content['data']

        #final_data = tool_data.get('data',{})
        if final_data and isinstance(final_data[0],dict):
            status_data = final_data[0]
            recived_parts_count = status_data.get('totalparts',0)
            recived_status = status_data.get('status',"")

            LOGGER.info(f"Mark Logic data preparation for job id : {processing_job_id} for downloading data: {recived_status=} ; {recived_parts_count=}")

        # Check if data exists
        if recived_status in ["succeeded","partial","failed"]:
            LOGGER.info(f"Mark Logic api is ready for data download on attempt {attempt} Starting get data Tool")
            return recived_status
        if attempt < max_retries:
                LOGGER.warning(f"job id : {processing_job_id}; Mark Logic data is not ready for download Waiting {retry_interval} seconds before retry...")
                await asyncio.sleep(retry_interval)
    
    return recived_status


async def extract_data_from_part_numbers(part_numbers,tool_name= DENODO_TOOL_NAME):
    """
    Retrieve inventory data from Denodo MCP for the specified part numbers.
    """

    LOGGER.info("----------------Starting data download through AI Gateway -----------------")
    start_time = time.time()
    processing_job_id = None

    try:

        async with httpx.AsyncClient(
            timeout=httpx.Timeout(None),  # No timeout
            headers={
                "Authorization": f"Bearer {DENODO_AI_GATEWAY_API_KEY}",
                "Content-Type": "application/json",
            },
        ) as http_client:

            LOGGER.info(
                "Connecting to AI gateway LiteLLM endpoint: %s",
                DENODO_MCP_ENDPOINT,
            )

            async with streamable_http_client(
                DENODO_MCP_ENDPOINT,
                http_client=http_client,
                max_sse_event_size=200 * 1024 * 1024,  # 200 MB
            ) as (read_stream, write_stream):

                LOGGER.info("AI gateway LiteLLM connection established")

                async with ClientSession(
                    read_stream,
                    write_stream,
                ) as server_session:

                    # -----------------------------
                    # Initialize MCP Session
                    # -----------------------------
                    LOGGER.info("Initializing Denodo MCP session")

                    await server_session.initialize()

                    LOGGER.info("Denodo MCP session initialized successfully")

                    # LOGGER.info("Fetching available tools")
                    # tools = await server_session.list_tools()
                    # for tool in tools.tools:
                    #     LOGGER.info("Tool Name: %s", tool.name)

                    # -----------------------------
                    # Create Processing Job
                    # -----------------------------
                    LOGGER.info(f"Creating Marklogic processing job for {len(part_numbers)} part numbers; part numbers = {part_numbers}")

                    processing_job_id, totalparts_count = (
                        await create_jobid_for_parts(
                            server_session,
                            tool_name,
                            part_numbers,
                        )
                    )

                    LOGGER.info(
                        "Processing Job Created | JobId=%s | TotalParts=%s",
                        processing_job_id,
                        totalparts_count,
                    )

                    if not processing_job_id:
                        LOGGER.warning("No processing job id received from Mark Logic")
                        return final_data

                    # -----------------------------
                    # Wait for Data Preparation
                    # -----------------------------
                    LOGGER.info("Waiting 30 seconds before status check to download data from Marklogic")

                    await asyncio.sleep(30)

                    # -----------------------------
                    # Check Status
                    # -----------------------------
                    status = await get_data_preparation_status(
                        server_session,
                        tool_name,
                        processing_job_id,
                        totalparts_count,
                    )

                    LOGGER.info("Data Preparation Status = %s", status,)

                    # -----------------------------
                    # Download Data
                    # -----------------------------
                    LOGGER.info("Downloading prepared data from Marklogic using denodo tool")

                    final_data = await get_parts_data(
                        server_session,
                        tool_name,
                        processing_job_id,
                        totalparts_count,
                    )

                    # -----------------------------
                    # Payload Diagnostics
                    # -----------------------------
                    try:
                        payload_size_bytes = len(
                            json.dumps(
                                final_data,
                                ensure_ascii=False,
                            ).encode("utf-8")
                        )

                        if payload_size_bytes < (1024 * 1024):
                            payload_size = payload_size_bytes / 1024
                            payload_unit = "KB"
                        else:
                            payload_size = payload_size_bytes / (1024 * 1024)
                            payload_unit = "MB"

                        LOGGER.info(
                            "Downloaded payload size = %.2f %s (%s bytes)",
                            payload_size,
                            payload_unit,
                            payload_size_bytes,
                        )

                    except Exception:
                        LOGGER.warning(
                            "Unable to calculate payload size",
                            exc_info=True,
                        )


                    LOGGER.info("Inventory data download completed successfully")

                    # json_output_file = "parts_data_from_denodo.json"
                    # with open(json_output_file, "w", encoding="utf-8") as file:
                    #     json.dump(final_data, file, indent=4,ensure_ascii=False)
                    # print(f'Json saved to {json_output_file}')
                    end_time = time.time()
                    total_time = end_time - start_time
                    LOGGER.info(f"Job Id : {processing_job_id}, time consumed : {total_time:.2f} seconds, Part numbers = {part_numbers}")
                    return final_data

    except httpx.ReadTimeout:
        LOGGER.error(
            "ReadTimeout while communicating with Denodo MCP endpoint",
            exc_info=True,
        )

    except Exception as ex:
        LOGGER.error(
            "Failed to download inventory data from Marklogic using Denodo Tool. Error: %s",
            str(ex),
            exc_info=True,
        )
    end_time = time.time()
    total_time = end_time - start_time
    LOGGER.info(f"Job Id : {processing_job_id}, time consumed : {total_time:.2f} seconds, Part numbers = {part_numbers}")
    return final_data
    

async def main():

    start_time = time.time()

    parts_list1 =['TC3EGM063189R0001', 'TC3EST000225-2720', 'TC3EST000299-9673N', 'TC3EGM065000-2014', 'TC960006952N', 'TC3EGH489027-3672', 'TC500070510', 'TC500136413', 'TC3EGM222700R0001', 'TCGMN448857P0580']
    parts_list =['TC3EGM065000-2014'] + parts_list1
    #parts_list = ['1419749','100006382']

    
    print(f"{parts_list =}")
    server_availability = await check_denodo_mcp_server_availability()
    print(f"{server_availability=}")
    if server_availability:
        await extract_data_from_part_numbers(parts_list,tool_name = DENODO_TOOL_NAME)

    end_time = time.time()
    total_time = end_time - start_time
    print(f"Total execution time: {total_time:.2f} seconds")


async def test1():

    http_client = httpx.AsyncClient(
        headers={
            "Authorization": f"Bearer {DENODO_AI_GATEWAY_API_KEY}",
            "Content-Type": "application/json",
        }
    )

    async with streamable_http_client(DENODO_MCP_ENDPOINT,http_client=http_client,) as (read_stream, write_stream):

        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()

            tools = await session.list_tools()
            print(tools)


if __name__ == "__main__":

    asyncio.run(main())

