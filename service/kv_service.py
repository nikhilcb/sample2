import json
import os
from azure.identity import DefaultAzureCredential
from azure.keyvault.secrets import SecretClient
from azure.identity import ClientSecretCredential


from dotenv import load_dotenv
load_dotenv()

class LoadSecrets:
    _config = None

    @classmethod
    def load(cls):
        if cls._config is None:
            vault_url = os.environ["KEY_VAULT_URL"]
            credential = ClientSecretCredential(
                tenant_id=os.environ["AZURE_TENANT_ID"],
                client_id=os.environ["AZURE_CLIENT_ID"],
                client_secret=os.environ["AZURE_CLIENT_SECRET"]
            )
            client = SecretClient(
                vault_url=vault_url,
                credential=credential
            )

            secret_value = client.get_secret("appSecrets").value
            cls._config = json.loads(secret_value)

        return cls._config
