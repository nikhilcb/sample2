import requests
import json
from cryptography.fernet import Fernet
import os,  sys
from dotenv import load_dotenv
from datetime import datetime, timedelta, UTC
from ingetion_tools.logger import logger
from service.kv_service import LoadSecrets

config = LoadSecrets.load()

# Load environment variables from .env file
sys.path.append(os.path.dirname(os.path.dirname(__file__)))
# load_dotenv()

# # Config (better to move to YAML/env later)
# Displayname = os.getenv("Displayname")
# CLIENT_ID = os.getenv("AZURE_CLIENT_ID")
# TENANT_ID = os.getenv("AZURE_TENANT_ID")
# CLIENT_SECRET = os.getenv("AZURE_CLIENT_SECRET")

Displayname = config["Displayname"]
CLIENT_ID = config["AZURE_CLIENT_ID"]
TENANT_ID = config["AZURE_TENANT_ID"]
CLIENT_SECRET = config["AZURE_CLIENT_SECRET"]

USERNAME = config["EMAIL_USERNAME"]
PASSWORD = config["EMAIL_PASSWORD"]
fernet_key = config["FERNET_KEY"].encode("utf-8")

TOKEN_URL = (
    f"https://login.microsoftonline.com/"
    f"{TENANT_ID}/oauth2/v2.0/token"
)

SHAREPOINT_TOKEN_FILE = (
    "ingetion_tools/sharepoint_token.json"
)


def load_sharepoint_token():

    if not os.path.exists(
        SHAREPOINT_TOKEN_FILE
    ):
        return None

    with open(
        SHAREPOINT_TOKEN_FILE,
        "r"
    ) as f:
        token_data = json.load(f)
        encrypted_token = token_data.get("access_token")
        cipher = Fernet(fernet_key)
        decrypted_token = cipher.decrypt(encrypted_token.encode("utf-8")).decode('utf-8')
        token_data["access_token"] = decrypted_token
        return token_data


def save_sharepoint_token(
    token_response
):

    expires_in = token_response.get(
        "expires_in",
        3600
    )

    expiry_time = (
        datetime.now(UTC)
        + timedelta(
            seconds=expires_in - 120
        )
    )
    access_token = token_response["access_token"]
    cipher = Fernet(fernet_key)
    encrypted_token = cipher.encrypt(access_token.encode("utf-8")).decode("utf-8")
    token_data = {
        "access_token":
            encrypted_token,

        "expiry_time":
            expiry_time.isoformat()
    }

    with open(
        SHAREPOINT_TOKEN_FILE,
        "w"
    ) as f:
        json.dump(
            token_data,
            f,
            indent=4
        )  


def is_sharepoint_token_valid(
    token_data
):

    if not token_data:
        return False

    expiry_time = datetime.fromisoformat(
        token_data["expiry_time"]
    )

    return (
        datetime.now(UTC)
        < expiry_time
    )


def generate_sharepoint_token():

    print(
        "Generating SharePoint token..."
    )

    # payload = {
    #     "grant_type":
    #         "client_credentials",

    #     "client_id":
    #         CLIENT_ID,

    #     "client_secret":
    #         CLIENT_SECRET,

    #     "scope":
    #         "https://graph.microsoft.com/.default"
    # }
    payload = {
        "grant_type": "password",
        "client_id": CLIENT_ID,
        "client_secret": CLIENT_SECRET,
        "username": USERNAME,
        "password": PASSWORD,
        "scope": (
            "https://graph.microsoft.com/Sites.Read.All offline_access openid profile"
        )
    }
    response = requests.post(
        TOKEN_URL,
        data=payload,
        timeout=30
    )

    response.raise_for_status()

    token_response = response.json()

    save_sharepoint_token(
        token_response
    )

    return token_response[
        "access_token"
    ]


def get_sharepoint_token():

    try:

        token_data = (
            load_sharepoint_token()
        )

        if (
            token_data
            and
            is_sharepoint_token_valid(
                token_data
            )
        ):

            print(
                "Using cached SharePoint token"
            )

            return token_data[
                "access_token"
            ]

        return generate_sharepoint_token()

    except Exception as e:

        print(
            f"Token cache error: {e}"
        )

        return generate_sharepoint_token()
