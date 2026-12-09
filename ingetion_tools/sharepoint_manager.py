import requests
from pathlib import Path
import uuid
from ingetion_tools.sharepoint_auth import get_sharepoint_token
import os
from dotenv import load_dotenv
from ingetion_tools.logger import logger
from urllib.parse import quote

from service.kv_service import LoadSecrets

config = LoadSecrets.load()
DRIVE_ID = config['DRIVE_ID']
# load_dotenv()
# DRIVE_ID = os.getenv("DRIVE_ID")

class SharePointStorage:

    def __init__(
        self,
    ):

        # self.drive_id = os.getenv("DRIVE_ID")
        self.drive_id = DRIVE_ID

        self.access_token = (
            get_sharepoint_token()
        )

    def upload_file(
        self,
        folder_path,
        filename,
        content
    ):
        try:
            encoded_filename = quote(filename, safe="")
            upload_url = (
                f"https://graph.microsoft.com/v1.0/drives/{self.drive_id}"
                f"/root:/{folder_path}/{encoded_filename}:/content"
            )
            self.access_token = (
                get_sharepoint_token()
            )

            response = requests.put(
                upload_url,
                headers={
                    "Authorization": f"Bearer {self.access_token}"
                },
                data=content
            )

            return response.json()
        except Exception as ex:
            logger.exception(
                f"Failed to upload file {filename}: {ex}"
            )
