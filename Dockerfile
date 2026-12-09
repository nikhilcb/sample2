# ──────────────────────────────────────────────────────────────────────────────
# Runtime image
# ──────────────────────────────────────────────────────────────────────────────
FROM python:3.14-slim

WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && python -c "import six; from azure.storage.blob import BlobServiceClient; print('Dependency check passed')"

# Copy environment file and application source
COPY .env .
COPY . .

# Ensure Python output is not buffered (good for log streaming in ACI / ACA)
ENV PYTHONUNBUFFERED=1

# # USER scheduler
CMD ["python", "orchestrator.py"]
# CMD ["python", "orchestrate_ingestion.py"]

# ENTRYPOINT ["python", "-m"]

# CMD ["agents.inventory_agent"]
