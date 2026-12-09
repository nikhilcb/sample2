import os
import json
from ingetion_tools.logger import logger

DELTA_FILE = "config/delta_links.json"

def load_deltas():
    if not os.path.exists(DELTA_FILE):
        return {}
    with open(DELTA_FILE, "r") as f:
        return json.load(f)

def save_deltas(data):
    with open(DELTA_FILE, "w") as f:
        json.dump(data, f, indent=2)

def get_delta(mailbox):
    return load_deltas().get(mailbox)

def update_delta(mailbox, delta_link):
    data = load_deltas()
    data[mailbox] = delta_link
    save_deltas(data)