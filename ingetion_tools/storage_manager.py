from azure.storage.blob import BlobServiceClient
from azure.identity import DefaultAzureCredential, ManagedIdentityCredential
import json
import uuid
from ingetion_tools.logger import logger
from azure.storage.blob import generate_blob_sas, BlobSasPermissions
from datetime import datetime, timedelta
import logging
from urllib.parse import quote

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
)


class StorageManager:
    def __init__(
        self,
        AZURE_STORAGE_ACCOUNT_URL: str,
        CONTAINER_NAME: str
    ):
        
        credential = DefaultAzureCredential()

        self.client = BlobServiceClient(
            account_url=AZURE_STORAGE_ACCOUNT_URL,
            credential=credential
        )
        self.container = self.client.get_container_client(CONTAINER_NAME)

    # Generic existence check
    def blob_exists(self, path):
        try:
            return self.container.get_blob_client(path).exists()
        except Exception as e:
            logger.error(f"Blob check failed: {e}")
            return False

    # Upload metadata
    def upload_metadata(self, path, data):
        try:
            self.container.get_blob_client(path).upload_blob(
                json.dumps(data),
                overwrite=False
            )
        except Exception as e:
            logger.error(f"Metadata upload failed: {e}")

    # Upload attachments
    def upload_attachment(self, base_path, filename, content):
        try:
            unique_name = f"{uuid.uuid4()}_{filename}"
            encoded_filename = quote(unique_name, safe="")
            path = f"{base_path}/attachments/{encoded_filename}"

            self.container.get_blob_client(path).upload_blob(
                content,
                overwrite=False
            )
        except Exception as e:
            logger.error(f"Attachment upload failed: {e}")

    # Delta handling
    def read_delta(self, key):
        try:
            blob = self.container.get_blob_client(f"delta-links/{key}.txt")
            return blob.download_blob().readall().decode()
        except Exception:
            return None

    def write_delta(self, key, delta):
        self.container.get_blob_client(
            f"delta-links/{key}.txt"
        ).upload_blob(delta, overwrite=True)

    # DEDUP CHECK (CRITICAL FIX) -- Needs Optimization
    def email_exists(self, country, mailbox, email_id):
        try:
            prefix = f"{country}/{mailbox}/"

            blobs = self.container.list_blobs(name_starts_with=prefix)

            for blob in blobs:
                if f"/{email_id}/" in blob.name:
                    return True

            return False

        except Exception as e:
            logger.error(f"Error checking email existence: {e}")
            return False

    def upload_html(self, path, html_content):
        try:
            self.container.get_blob_client(path).upload_blob(
                html_content,
                overwrite=False,
                content_type="text/html"
            )
        except Exception as e:
            logger.error(f"HTML upload failed: {e}")
    
    def generate_sas_url(self, account_name, container_name, blob_path, account_key):

        sas_token = generate_blob_sas(
            account_name=account_name,
            container_name=container_name,
            blob_name=blob_path,
            account_key=account_key,
            permission=BlobSasPermissions(read=True),
            expiry=datetime.utcnow() + timedelta(days=30)  # ⏱ expires in 1 hour
        )

        url = f"https://{account_name}.blob.core.windows.net/{container_name}/{blob_path}?{sas_token}"
        return url

    # Generic existence check
    def list_attachments(self, name_starts_with=None):
        try:
            # List all blobs inside attachments folder
            blobs_list = self.container.list_blobs(name_starts_with=name_starts_with)
            return blobs_list
        except Exception as e:
            logger.error(f"Blob listing for attachments failed: {e}")
            return False

    # Upload metadata
    def upload_text(self, path, data):
        try:
            self.container.get_blob_client(path).upload_blob(
                data,
                overwrite=True
            )
        except Exception as e:
            logger.error(f"Metadata upload failed: {e}")
