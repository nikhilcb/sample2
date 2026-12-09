import requests
import time
from ingetion_tools.logger import logger
from ingetion_tools.token_manager import get_access_token

class GraphClient:

    def __init__(self, access_token):
        self.headers = {
            "Authorization": f"Bearer {access_token}",
            "Prefer": 'outlook.body-content-type="html"'
        }

    def get_json(self, url, retries=3):
        for attempt in range(retries):
            try:
                log_entry = f"GRAPH REQUEST URL: {url}\n\nheaders: {self.headers}\n\n"
                logger.info(
                    f"GRAPH REQUEST URL: {url}\n\n"
                )
                response = requests.get(url, headers=self.headers, timeout=30)
                logger.info(
                    f"Response Status: {response.status_code}\n\n"
                )
                if response.status_code == 200: 

                    return response.json()
                elif response.status_code == 401:
                    token = get_access_token()
                    self.headers = {
                        "Authorization": f"Bearer {token}",
                        "Prefer": 'outlook.body-content-type="html"'
                    }
                    retry_after = int(response.headers.get("Retry-After", 2))
                    time.sleep(retry_after)

                elif response.status_code in [429, 500, 502, 503]:
                    retry_after = int(response.headers.get("Retry-After", 2))
                    logger.warning(f"Retrying {url} after {retry_after}s")
                    time.sleep(retry_after)

                else:
                    logger.error(f"Graph API error: {response.text}")
                    response.raise_for_status()

            except Exception as e:
                logger.info(
                    f"GRAPH REQUEST URL INSIDE EXCEPTION: {url}\n\nheaders: {self.headers}\n\n"
                )
                logger.error(f"Graph API exception: {e}")
                if attempt == retries - 1:
                    raise

        return None

    def get_binary(self, url, retries=3):
        for attempt in range(retries):
            try:
                response = requests.get(url, headers=self.headers, timeout=30)

                if response.status_code == 200:
                    return response.content

                elif response.status_code in [429, 500, 502, 503]:
                    time.sleep(2**attempt)

                else:
                    response.raise_for_status()

            except Exception as e:
                if attempt == retries - 1:
                    raise
