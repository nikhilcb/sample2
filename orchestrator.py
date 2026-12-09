"""
Orchestrator using Microsoft Agent Framework agents as tools.
Runs IngestionAgent -> EmailReadAgent -> SummaryAgent sequentially.
Each specialist owns one existing tool. Email processing still submits inventory
data before the summary step; extraction, persistence, and folder moves are unchanged.
"""
import json
import asyncio
import os, sys
import time
from dotenv import load_dotenv
from itertools import zip_longest
import pickle
import uuid
sys.path.append(os.path.dirname(os.path.dirname(__file__)))

from utils.agent_utils import Extract_date, is_duplicate, move_folder_by_id
from agents.email_ingestion_agent import invoke_ingestion_tool
from agents.inventory_agent import invoke_mcp_data_download_and_summery
from agents.email_agent import email_read_tool
from tracing import get_tracer
import logging
import yaml
from datetime import datetime, UTC
from service.kv_service import LoadSecrets
import executor_context

config = LoadSecrets.load()

LOGGER = logging.getLogger(__name__)

# Load environment variables from .env file
load_dotenv()
tracer = get_tracer(__name__)

STORAGE_ACCOUNT_URL = config["AZURE_STORAGE_ACCOUNT_URL"]
STORAGE_ACCOUNT_KEY = config["AZURE_STORAGE_ACCOUNT_KEY"]
CONTAINER_NAME = config["CONTAINER_NAME"]

from agent_framework import Agent, SupportsChatGetResponse, tool
from agent_framework.openai import OpenAIChatCompletionClient


AZURE_OPENAI_ENDPOINT = config["AZURE_OPENAI_ENDPOINT"]
AZURE_OPENAI_API_KEY = config["AZURE_OPENAI_API_KEY"]

from openai import AzureOpenAI
openai_client = AzureOpenAI(
    api_version="2024-12-01-preview",
    azure_endpoint=AZURE_OPENAI_ENDPOINT,
    api_key=AZURE_OPENAI_API_KEY,
)

db_config = {
    "host":  config["HOST"],
    "database": config["DBNAME"],
    "user": config["USER"],
    "password": config["PASSWORD"],
    "port": config["PORT"],
    "sslmode": "require",
    "connect_timeout": 5
}

def create_agent(client: SupportsChatGetResponse) -> Agent:
    """Delegate to single-tool specialists without changing the processing steps."""
    worker_instructions = (
        "You execute one step of site enquiry processing. "
        "Call your only tool exactly once with the exact supplied arguments. "
        "Wait for completion and return its result without changing, inventing, "
        "or omitting data. Do not retry: these tools can have side effects. "
        "If the tool fails or returns an error, report the failed step and "
        "the error; never claim success. If it returns no data, report only "
        "that the tool completed without returning data."
    )
    ingestion_agent = Agent(
        client=client,
        name="IngestionAgent",
        description="Ingest site emails before email processing starts.",
        instructions=(
            worker_instructions
            + " Your tool is invoke_ingestion_tool. Pass the supplied site_name "
            "as its country argument."
        ),
        tools=[invoke_ingestion_tool],
    )
    email_read_agent = Agent(
        client=client,
        name="EmailReadAgent",
        description="Read and process ingested emails, then submit inventory data.",
        instructions=(
            worker_instructions
            + " Your tool is email_read_tool. Pass site_name and the complete "
            "emails string exactly as supplied, including every comma-separated "
            "mailbox. The tool handles extraction, database writes, folder moves, "
            "and inventory submission; do not perform those actions yourself."
        ),
        tools=[email_read_tool],
    )
    summary_update_agent = Agent(
        client=client,
        name="SummaryAgent",
        description="Update the summary table from MQ messages after email processing.",
        instructions=(
            worker_instructions
            + " Your tool is invoke_summery. Call it with no arguments."
        ),
        tools=[invoke_mcp_data_download_and_summery],
    )
    return Agent(
        client=client,
        name="PlaceOrchestrator",
        instructions="""
You are an orchestrator responsible for processing site enquiries.

For every site processing request, you MUST delegate to the following agents
sequentially and in exactly this order:

1. IngestionAgent
   - Delegate first, supplying the exact site_name in the task.
   - Tell it to call invoke_ingestion_tool with site_name as country.
   - Wait until the agent and its tool complete before proceeding.

2. EmailReadAgent
   - Delegate second, supplying the complete site object in the task.
   - Include the exact site_name and complete emails string.
   - Tell it to call email_read_tool with site_name and emails.
   - Wait for email processing AND inventory submission to complete.

3. SummaryAgent
   - Delegate third.
   - Tell it to call invoke_mcp_data_download_and_summery tool with no arguments to update the
     summary table from MQ messages.
   - Wait until the agent and its tool complete.

Required execution order:

IngestionAgent -> EmailReadAgent -> SummaryAgent

Important rules:
- Call each agent exactly once for a successful site processing request.
- Never call the agents in parallel or in the same response.
- Never change the order.
- Never call EmailReadAgent before IngestionAgent completes.
- Never call SummaryAgent before EmailReadAgent completes.
- Copy site data verbatim; do not shorten the emails string or invent inputs.
- These agents are your only tools; do not call their underlying tools directly.
- Do not call unrelated tools.
- If an agent or its tool fails or reports an error, stop the workflow and
  report the failed step. Do not retry or continue to later agents.
- After all three agents complete, return a concise summary of their results.
- Do not claim records were processed or persisted unless a tool reports it.
""",
        tools=[
            ingestion_agent.as_tool(),
            email_read_agent.as_tool(),
            summary_update_agent.as_tool(),
        ]
    )

async def orchestrator_agent_call(site: dict, session_id:str):

    client = OpenAIChatCompletionClient(
        model=config["AZURE_OPENAI_DEPLOYMENT"],
        base_url=config["AZURE_OPENAI_ENDPOINT"],
        api_key=config["AZURE_OPENAI_API_KEY"],
    )
    client.function_invocation_configuration["include_detailed_errors"] = True
    async with create_agent(client) as agent:
        response = await agent.run(
            f"""
Process the following site.

site_name: {site['site_name']}
emails: {site['emails']}

Complete site object:
{json.dumps(site)}

Delegate to IngestionAgent, then EmailReadAgent, then SummaryAgent sequentially.
"""
        )

        return response

async def run_orchestrator():
    session_id = str(uuid.uuid4())
    executor_context.SESSION_ID = str(uuid.uuid4())

    with open(
        "ingetion_tools/site-email-config.yaml",
        "r",
        encoding="utf-8"
    ) as file:
        yaml_data = yaml.safe_load(file)

    for site in yaml_data["sites"]:

        LOGGER.info(
            "Starting orchestration for %s",
            site["site_name"]
        )

        try:
            response = await orchestrator_agent_call(site,session_id)

            print(response)

            LOGGER.info(
                "Orchestration completed for %s",
                site["site_name"]
            )

        except Exception:
            LOGGER.exception(
                "Orchestration failed for %s",
                site["site_name"]
            )
            raise

if __name__ == "__main__":
    asyncio.run(
        run_orchestrator()
    )
