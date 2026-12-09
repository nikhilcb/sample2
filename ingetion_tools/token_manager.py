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

# Config (better to move to YAML/env later)
# Displayname = os.getenv("Displayname")
# CLIENT_ID = os.getenv("AZURE_CLIENT_ID")
# TENANT_ID = os.getenv("AZURE_TENANT_ID")
# CLIENT_SECRET = os.getenv("AZURE_CLIENT_SECRET")
 
# USERNAME = os.getenv("EMAIL_USERNAME")
# PASSWORD = os.getenv("EMAIL_PASSWORD")

Displayname = config["Displayname"]
CLIENT_ID = config["AZURE_CLIENT_ID"]
TENANT_ID = config["AZURE_TENANT_ID"]
CLIENT_SECRET = config["AZURE_CLIENT_SECRET"]
 
USERNAME = config["EMAIL_USERNAME"]
PASSWORD = config["EMAIL_PASSWORD"]
fernet_key = config["FERNET_KEY"].encode("utf-8")

TOKEN_URL = f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/v2.0/token"
TOKEN_FILE = "ingetion_tools/tokens.json"


# Load token if exists
def load_token():
    if not os.path.exists(TOKEN_FILE):
        return None
    
    with open(TOKEN_FILE, "r") as f:
        token_data = json.load(f)
        encrypted_token = token_data.get("access_token")
        cipher = Fernet(fernet_key)
        decrypted_token = cipher.decrypt(encrypted_token.encode("utf-8")).decode('utf-8')
        token_data["access_token"] = decrypted_token
        return token_data


# Save token with expiry time
def save_token(token_response):
    expires_in = token_response.get("expires_in", 3600)

    expiry_time = datetime.now(UTC) + timedelta(seconds=expires_in - 120)
    print(f"\n\nexpiry time of access token: {expiry_time}\n\n") 
    # subtract 2 minutes buffer
    access_token = token_response["access_token"]
    cipher = Fernet(fernet_key)
    encrypted_token = cipher.encrypt(access_token.encode("utf-8")).decode("utf-8")
    token_data = {
        "access_token": encrypted_token,
        "expiry_time": expiry_time.isoformat()
    }

    with open(TOKEN_FILE, "w") as f:
        json.dump(token_data, f)


# Check if token is valid
def is_token_valid(token_data):
    if not token_data:
        return False

    expiry_time = datetime.fromisoformat(token_data["expiry_time"])
    print(f"\n\nexpiry time iniso is valid: {expiry_time}\n\n")
    print(f"\n\ndatetime . now . utc : {datetime.now(UTC)}\n\n")
    return datetime.now(UTC) < expiry_time


# Generate new token
def generate_new_token():
    print("Generating new access token...")

    payload = {
        "grant_type": "password",
        "client_id": CLIENT_ID,
        "client_secret": CLIENT_SECRET,
        "username": USERNAME,
        "password": PASSWORD,
        "scope": "https://graph.microsoft.com/Mail.Read offline_access openid profile"
    }
    print("\nGenerating new token here\n")
    response = requests.post(TOKEN_URL, data=payload)

    # token_body = {
    #     "grant_type": "client_credentials",
    #     "client_id": CLIENT_ID,
    #     "client_secret": CLIENT_SECRET,
    #     "scope": "https://graph.microsoft.com/.default"
    # }
    # token_url = (
    #     f"https://login.microsoftonline.com/"
    #     f"{TENANT_ID}/oauth2/v2.0/token"
    # )
    # response = requests.post(
    #     token_url,
    #     data=token_body,
    #     headers={
    #         "Content-Type":
    #             "application/x-www-form-urlencoded"
    #     }
    # )

    if response.status_code != 200:
        raise Exception(f"Token generation failed: {response.text}")

    token_response = response.json()
    save_token(token_response)
    print("\n saving the newly generated token here\n")

    return token_response["access_token"]


# Main function to get valid token
def get_access_token():
    try:
        token_data = load_token()
 
        if token_data and is_token_valid(token_data):
            print("\nUsing cached access token\n")
            return token_data["access_token"]
        else:
            return generate_new_token()
    except:
        logger.error("not getting valid access token")
        return generate_new_token()
