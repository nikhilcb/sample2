"""Utility helpers for blob movement and datetime normalization."""

import logging
import time
from azure.storage.blob import BlobServiceClient
from bs4 import BeautifulSoup
import redis
from azure.identity import DefaultAzureCredential
from service.kv_service import LoadSecrets
# from agent_framework import Agent, tool
config = LoadSecrets.load()
credential = DefaultAzureCredential()

REDIS_HOST = config["REDIS_HOST"]
REDIS_PORT = config["REDIS_PORT"]
REDIS_USERNAME = config["REDIS_USERNAME"]

logger = logging.getLogger(__name__)

TTL_SECONDS = 1 * 24 * 60 * 60  # 1 day

def move_folder_by_id(
    storage_account_url: str,
    storage_account_key: str,
    container_name: str,
    source_root: str,
    destination_root: str,
    folder_id: str,
) -> None:
    """
    Move a folder (e.g. id1) from source_root to destination_root
    without knowing the intermediate path.

    Example:
        fold1/folder1/folder2/folder11/id1/*
            ->
        fold2/folder1/folder2/folder11/id1/*
    """

    blob_service_client = BlobServiceClient(
        account_url=storage_account_url,
        credential=storage_account_key,
    )

    container_client = blob_service_client.get_container_client(container_name)
    source_prefix = None

    # Find the folder path containing id1
    for blob in container_client.list_blobs(name_starts_with=f"{source_root}/"):
        parts = blob.name.split("/")

        if folder_id in parts:
            idx = parts.index(folder_id)
            source_prefix = "/".join(parts[: idx + 1]) + "/"
            break

    if not source_prefix:
        raise ValueError(
            f"Folder '{folder_id}' not found under '{source_root}'"
        )

    destination_prefix = source_prefix.replace(
        f"{source_root}/",
        f"{destination_root}/",
        1,
    )

    logger.info("Source Prefix: %s", source_prefix)
    logger.info("Destination Prefix: %s", destination_prefix)

    moved_count = 0

    for blob in container_client.list_blobs(name_starts_with=source_prefix):

        source_blob_name = blob.name
        destination_blob_name = source_blob_name.replace(
            source_prefix,
            destination_prefix,
            1,
        )

        source_blob_client = container_client.get_blob_client(source_blob_name)
        destination_blob_client = container_client.get_blob_client(
            destination_blob_name
        )

        destination_blob_client.start_copy_from_url(
            source_blob_client.url
        )

        while True:
            props = destination_blob_client.get_blob_properties()

            if props.copy.status == "success":
                break

            if props.copy.status != "pending":
                raise RuntimeError(
                    f"Copy failed for {source_blob_name}"
                )

            time.sleep(0.5)

        source_blob_client.delete_blob()
        moved_count += 1

    logger.info(
        "Move completed. %d blobs moved from %s to %s",
        moved_count,
        source_prefix,
        destination_prefix,
    )

def Extract_date(datetime_str: str) -> str:
    """Extract YYYY-MM-DD from ISO-like datetime string."""
    return datetime_str.split("T")[0]


# TTL_SECONDS = 86400  # 24 hours

def is_duplicate(f1, f2, f3, f4, f5):
    token = credential.get_token(
        "https://redis.azure.com/.default"
    )

    r = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        username=REDIS_USERNAME,
        password=token.token,
        ssl=True,
        decode_responses=True
    )
    # Normalize inputs
    f1 = str(f1).strip().lower()
    f2 = str(f2).strip().lower()
    f3 = str(f3).strip().lower()
    f4 = str(f4).strip().lower()
    f5 = str(f5).strip().lower()

    # Composite key
    key = f"{f1}:{f2}:{f3}:{f4}:{f5}"
    # logger.info(f"redis key: {key}")
    # Set only if key does not exist
    was_set = r.set(
        key,
        "1",
        ex=TTL_SECONDS,
        nx=True
    )
    logger.info("was set: %s", {was_set})
    # True => duplicate
    return was_set is None

def html_table_to_text(html):
    if not html or not isinstance(html, str):
        return ""
    
    try:
        soup = BeautifulSoup(html, "html.parser")
    except Exception as e:
        logger.warning("Failed to parse HTML: %s", e)
        return ""

    # Return plain text in document order without table reformatting.
    text = soup.get_text(separator="\n")
    lines = [line.rstrip() for line in text.splitlines()]
    non_empty_lines = [line for line in lines if line.strip()]
    return "\n".join(non_empty_lines)
