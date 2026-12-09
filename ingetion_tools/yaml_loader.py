import yaml


# Load YAML config
def load_site_emails(file_path):
    with open(file_path, "r") as file:
        data = yaml.safe_load(file)
    return data["sites"]

# Get emails for a specific country/site
def get_emails_for_country(sites, country):
    for site in sites:
        if site["site_name"].lower() == country.lower():
            # Split comma-separated string into list
            return [email.strip() for email in site["emails"].split(",")]
    return []

# Get emails to ignore for a specific country/site
def get_emails_to_ignore_for_country(sites, country):
    for site in sites:
        if site["site_name"].lower() == country.lower():
            # Split comma-separated string into list
            return [email.strip() for email in site["emails_to_ignore"].split(",")]
    return []
