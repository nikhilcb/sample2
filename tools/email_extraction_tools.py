"""Blob-backed text, grouping, and procurement extraction utilities."""

import json
import io
import logging
import os
import re
from typing import Any

from azure.ai.documentintelligence import DocumentIntelligenceClient
from azure.core.credentials import AzureKeyCredential
from azure.storage.blob import BlobServiceClient
from dotenv import load_dotenv
from PIL import Image

from azure.identity import DefaultAzureCredential
from service.kv_service import LoadSecrets
from io import BytesIO
from openpyxl import load_workbook

config = LoadSecrets.load()

load_dotenv()
LOGGER = logging.getLogger(__name__)

# DOC_INT_ENDPOINT = os.getenv("DOC_INT_ENDPOINT")
# DOC_INT_KEY = os.getenv("DOC_INT_KEY")
# STORAGE_ACCOUNT_URL = os.getenv("AZURE_STORAGE_ACCOUNT_URL")
# STORAGE_ACCOUNT_KEY = os.getenv("AZURE_STORAGE_ACCOUNT_KEY")
# CONTAINER_NAME = os.getenv("CONTAINER_NAME")

DOC_INT_ENDPOINT = config["DOC_INT_ENDPOINT"]
DOC_INT_KEY = config["DOC_INT_KEY"]
STORAGE_ACCOUNT_URL = config["AZURE_STORAGE_ACCOUNT_URL"]
STORAGE_ACCOUNT_KEY = config["AZURE_STORAGE_ACCOUNT_KEY"]
CONTAINER_NAME = config["CONTAINER_NAME"]

IMAGE_CONTENT_TYPES = {
    "png": "image/png",
    "jpg": "image/jpeg",
    "jpeg": "image/jpeg",
    "bmp": "image/bmp",
    "tif": "image/tiff",
    "tiff": "image/tiff",
    "webp": "image/webp",
}

EXCEL_CONTENT_TYPES = {
    "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
}

DELIVERY_HEADINGS = (
    "anlieferort",
    "leistungserfullungsort",
    "leistungserfuellungsort",
    "lieferort",
    "ihre lieferung",
    "lieferung / leistung",
    "lieferung bitte an",
)

ENQUIRY_HEADINGS = (
    "anfrage",
    "erinnerung zur anfrage",
    "anfragenummer",
)

DEADLINE_KEYWORD = (
    "abgabe der angebote",
    "frist fur die abgabe",
    "frist fuer die abgabe",
    "angebotsfrist endet",
    "deadline for submitting",
    "ortszeit der vergabestelle",
    "angebotsfrist",
)

SECTION_BOUNDINGS = (
    "anlieferort",
    "leistungserfullungsort",
    "leistungserfuellungsort",
    "lieferort",
    "liefertermin",
    "bindefrist",
    "abgabe der angebote",
    "ortszeit der vergabestelle",
)

PO_HEADINGS = (
    "purchase order date",
    "purchase order",
    "summe bestand"
)

VALIDITY_KEYWORD = (
    "bindefrist", 
    "binding period", 
    "bindet",
    "zuschlag",
)

POSITION_TOKEN_RE = re.compile(r"\b\d{5,6}\b")
POSITION_TEXT_TOKEN_RE = re.compile(r"(Sachnummer\s*/\s*Norm-Kurzbezeichnung|DB-Materialnummer|Dokument-Nr|Material number|part\s?Number|Materialnummer|Material)", re.IGNORECASE)
QUANTITY_TOKEN_RE = re.compile(r"\d+(?:[.,]\d+)?")

ATTACHMENT_TEXT_EXTENSIONS = (
    ".pdf",
    ".png",
    ".jpg",
    ".jpeg",
    ".bmp",
    ".tif",
    ".tiff",
    ".webp",
    ".xlsx",
)

_DOC_INT_MIN_DIMENSION = 50
_DOC_INT_MAX_DIMENSION = 10000

def _require_env(var_name: str, value: str | None) -> str:
    if not value:
        raise ValueError(f"Missing required environment variable: {var_name}")
    return value

def _get_container_client():
    """Create and return the Azure Blob container client used for extraction.

    Raises:
        RuntimeError: If the storage client cannot be created or the container
            client cannot be resolved.
        ValueError: If a required environment variable is missing.
    """
    try:
        storage_account_url = _require_env("AZURE_STORAGE_ACCOUNT_URL", STORAGE_ACCOUNT_URL)
        storage_account_key = _require_env("AZURE_STORAGE_ACCOUNT_KEY", STORAGE_ACCOUNT_KEY)
        container_name = _require_env("CONTAINER_NAME", CONTAINER_NAME)

        blob_service_client = BlobServiceClient(
            account_url=storage_account_url,
            credential=storage_account_key,
        )
        return blob_service_client.get_container_client(container_name)
    except Exception as exc:
        LOGGER.exception("Failed to create Azure Blob container client")
        raise RuntimeError("Failed to create Azure Blob container client") from exc

def _get_doc_client() -> DocumentIntelligenceClient:
    """Create and return the Azure Document Intelligence client used for OCR.

    Raises:
        RuntimeError: If the client cannot be created.
        ValueError: If a required environment variable is missing.
    """
    try:
        endpoint = _require_env("DOC_INT_ENDPOINT", DOC_INT_ENDPOINT)
        key = _require_env("DOC_INT_KEY", DOC_INT_KEY)

        return DocumentIntelligenceClient(
            endpoint=endpoint,
            credential=AzureKeyCredential(key),
        )
    except Exception as exc:
        LOGGER.exception("Failed to create Document Intelligence client")
        raise RuntimeError("Failed to create Document Intelligence client") from exc

def _get_content_type(file_path: str) -> str | None:
    ext = file_path.lower().rsplit(".", 1)[-1] if "." in file_path else ""

    if ext == "pdf":
        return "application/pdf"
    if ext in IMAGE_CONTENT_TYPES:
        return IMAGE_CONTENT_TYPES[ext]
    if ext in EXCEL_CONTENT_TYPES:
        return EXCEL_CONTENT_TYPES[ext]
    if ext == "txt":
        return None

    raise ValueError(f"Unsupported file type for text extraction: {file_path}")

def _get_extension(file_path: str) -> str:
    return file_path.lower().rsplit(".", 1)[-1] if "." in file_path else ""

def _document_result_to_text(result: Any) -> str:
    lines = []
    for page in getattr(result, "pages", []) or []:
        for line in getattr(page, "lines", []) or []:
            content = getattr(line, "content", "")
            if content:
                lines.append(content)

    if lines:
        return "\n".join(lines)

    paragraphs = []
    for paragraph in getattr(result, "paragraphs", []) or []:
        content = getattr(paragraph, "content", "")
        if content:
            paragraphs.append(content)

    if paragraphs:
        return "\n".join(paragraphs)

    return getattr(result, "content", "") or ""

def _normalize_image_dimensions(file_bytes: bytes) -> bytes:
    """Resize and re-encode an image so both dimensions are within Document
    Intelligence bounds [_DOC_INT_MIN_DIMENSION, _DOC_INT_MAX_DIMENSION].

    Both axes are clamped independently after scaling to guarantee neither
    exceeds the maximum (handles extreme aspect-ratio images).
    """
    with Image.open(io.BytesIO(file_bytes)) as image:
        image.load()
        width, height = image.size

        if width == 0 or height == 0:
            raise ValueError(f"Invalid image size {width}x{height} for OCR")

        scale = 1.0
        if max(width, height) > _DOC_INT_MAX_DIMENSION:
            scale = min(scale, _DOC_INT_MAX_DIMENSION / float(max(width, height)))
        if min(width, height) < _DOC_INT_MIN_DIMENSION:
            scale = max(scale, _DOC_INT_MIN_DIMENSION / float(min(width, height)))

        if scale != 1.0:
            new_width = max(_DOC_INT_MIN_DIMENSION, min(_DOC_INT_MAX_DIMENSION, int(round(width * scale))))
            new_height = max(_DOC_INT_MIN_DIMENSION, min(_DOC_INT_MAX_DIMENSION, int(round(height * scale))))
            image = image.resize((new_width, new_height), Image.Resampling.LANCZOS)

        if image.mode not in ("RGB", "L"):
            image = image.convert("RGB")

        out = io.BytesIO()
        image.save(out, format="PNG")
        return out.getvalue()


def _extract_excel_as_table(file_bytes: bytes) -> str:
    workbook = load_workbook(
        BytesIO(file_bytes),
        data_only=True,
        read_only=True,
    )

    output = []

    for sheet in workbook.worksheets:
        rows = list(sheet.iter_rows(values_only=True))

        # Remove completely empty rows
        rows = [
            row for row in rows
            if any(value is not None for value in row)
        ]

        if not rows:
            continue

        output.append(f"Sheet: {sheet.title}")

        for row in rows:
            values = [
                str(value).strip() if value is not None else ""
                for value in row
            ]

            output.append("| " + " | ".join(values) + " |")

        output.append("")

    return "\n".join(output)

def extract_text_from_attachments(file_path: str) -> str:
    container_client = _get_container_client()
    blob_client = container_client.get_blob_client(file_path)

    try:
        file_bytes = blob_client.download_blob().readall()
    except Exception as exc:
        LOGGER.exception("Failed to download blob for text extraction: %s", file_path)
        raise RuntimeError(f"Failed to download blob: {file_path}") from exc

    content_type = _get_content_type(file_path)
    if content_type is None:
        return file_bytes.decode("utf-8", errors="ignore")

    doc_client = _get_doc_client()
    ext = _get_extension(file_path)
    models_to_try = ["prebuilt-layout"]
    is_image = ext in IMAGE_CONTENT_TYPES

    if is_image:
        # Always normalize images before sending to avoid InvalidContentDimensions.
        try:
            file_bytes = _normalize_image_dimensions(file_bytes)
            content_type = "image/png"
        except Exception as norm_exc:
            LOGGER.warning(
                "Skipping image %s — cannot normalize dimensions for OCR "
                "(likely a decorative or unreadable image): %s",
                file_path,
                norm_exc,
            )
            return ""
        models_to_try.append("prebuilt-read")

    last_exc = None
    for model_id in models_to_try:
        try:
            poller = doc_client.begin_analyze_document(
                model_id,
                body=file_bytes,
                content_type=content_type,
            )
            result = poller.result()
            extracted_text = _document_result_to_text(result)

            if ext == "xlsx":
                # extracted_text_lower = extracted_text.lower()
                extracted_text_lower = _extract_excel_as_table(file_bytes).lower()
                if any(heading in extracted_text_lower for heading in PO_HEADINGS):
                    LOGGER.info(
                        "Returning empty string for %s as it is a purchase order",
                        file_path,
                    )
                    return "NA"

            if extracted_text.strip():
                if is_image:
                    print(f"\n{'='*80}")
                    # print(f"EXTRACTED TEXT FROM IMAGE: {file_path}")
                    # print(f"{'='*80}\n{extracted_text}\n{'='*80}\n")
                return extracted_text
            LOGGER.warning(
                "Document Intelligence returned empty text for blob %s using model %s",
                file_path,
                model_id,
            )
        except Exception as exc:
            last_exc = exc
            LOGGER.warning(
                "Document Intelligence extraction failed for blob %s using model %s: %s",
                file_path,
                model_id,
                exc,
            )

    if last_exc is not None:
        raise RuntimeError(f"Document extraction failed for blob: {file_path}") from last_exc

    raise RuntimeError(f"Document extraction returned empty text for blob: {file_path}")

def extract_text_from_json(json_path: str) -> Any:
    container_client = _get_container_client()
    blob_client = container_client.get_blob_client(json_path)

    try:
        json_bytes = blob_client.download_blob().readall()
    except Exception as exc:
        LOGGER.exception("Failed to download JSON blob: %s", json_path)
        raise RuntimeError(f"Failed to download JSON blob: {json_path}") from exc

    try:
        return json.loads(json_bytes.decode("utf-8"))
    except json.JSONDecodeError as exc:
        LOGGER.exception("Failed to decode JSON blob: %s", json_path)
        raise ValueError(f"Invalid JSON payload in blob: {json_path}") from exc

def _email_root_from_blob(blob_name: str) -> str:
    parts = blob_name.split("/")
    if "attachments" in parts:
        idx = parts.index("attachments")
        return "/".join(parts[:idx])
    return "/".join(parts[:-1])

def get_json_attachments_sets(container_client, name_starts_with: str) -> list[dict[str, Any]]:
    """Return grouped email folders with their metadata JSON and attachment blobs.

    The helper scans blobs under the requested prefix, groups them by email root
    folder, and returns only folders that contain an `email_metadata.json` blob.
    """
    grouped: dict[str, dict[str, Any]] = {}

    try:
        blobs = list(container_client.list_blobs(name_starts_with=name_starts_with))
    except Exception as exc:
        LOGGER.info("ERROR = %s", str(exc))
        LOGGER.exception(
            "Failed to list blobs for prefix: %s", name_starts_with
        )
        raise RuntimeError(f"Failed to list blobs for prefix: {name_starts_with}") from exc

    for blob in blobs:
        try:
            name = blob.name
            low = name.lower()
            root = _email_root_from_blob(name)

            if root not in grouped:
                grouped[root] = {"metadata_json": None, "pdfs": []}

            if low.endswith("email_metadata.json"):
                grouped[root]["metadata_json"] = name
            elif low.endswith(ATTACHMENT_TEXT_EXTENSIONS):
                grouped[root]["pdfs"].append(name)
        except Exception as exc:
            LOGGER.warning(
                "Skipping blob while grouping json/pdf sets: %s", exc
            )
            continue

    json_pdf_combo = []
    try:
        for root, item in grouped.items():
            metadata_json = item["metadata_json"]
            pdfs = sorted(item["pdfs"])
            if metadata_json:
                json_pdf_combo.append({"folder": root, "json": metadata_json, "pdfs": pdfs})
    except Exception as exc:
        LOGGER.exception("Failed to build json/pdf combo list")
        raise RuntimeError("Failed to build json/pdf combo list") from exc

    return json_pdf_combo

def preprocess_attachment_text(text: str) -> tuple[str, str]:
    cleaned = []
    for line in text.split("\n"):
        line_clean = line.strip()
        if not line_clean or all(ch in "_-=" for ch in line_clean):
            continue
        cleaned.append(line_clean)

    all_position_rows = []
    for i,line in enumerate(cleaned):
        match = POSITION_TOKEN_RE.search(line)
        match1 = POSITION_TEXT_TOKEN_RE.search(line)
        if match and int(match.group()) % 10 == 0:
            line_add = line + " " + " ".join(cleaned[i+1:i+15])
            all_position_rows.append(line_add)
        if match1:
            line_add = line + " " + " ".join(cleaned[i+1:i+90])
            all_position_rows.append(line_add)
    item_idx = next((i for i, x in enumerate(cleaned) if "00010" in x), 0)
    # print ('all_position_rows = \n',all_position_rows)
    request_ref_idx = next(
        (
            i
            for i, x in enumerate(cleaned)
            if any(token in x.lower() for token in ENQUIRY_HEADINGS)
        ),
        None,
    )
    request_ref_block = (
        cleaned[request_ref_idx : request_ref_idx + 8] if request_ref_idx is not None else []
    )

    delivery_block = []
    for idx, line in enumerate(cleaned):
        if any(heading in line.lower() for heading in DELIVERY_HEADINGS):
            delivery_block.extend(cleaned[idx : idx + 9] if idx is not None else [])

    liefertermin_idx = [i for i, x in enumerate(cleaned) if "liefertermin:" in x.lower()]
    liefertermin_block = [line for idx in liefertermin_idx for line in cleaned[idx : idx + 3]] if liefertermin_idx else []

    deadline_idx = next(
        (
            i
            for i, line in enumerate(cleaned)
            if any(keyword in line.lower() for keyword in DEADLINE_KEYWORD)
        ),
        None,
    )
    deadline_block = cleaned[deadline_idx : deadline_idx + 3] if deadline_idx is not None else []

    # validity_keywords = ("bindefrist", "binding period", "bindet","zuschlag")
    validity_idx = [
        i
        for i, line in enumerate(cleaned)
        if any(keyword in line.lower() for keyword in VALIDITY_KEYWORD)
    ]
    validity_block = [line for idx in validity_idx for line in cleaned[idx : idx + 5]] if validity_idx else []

    unique_position_rows = []
    for row in all_position_rows:
        unique_position_rows.append(row)

    combined_parts = [] #["\n".join(item_block)]
    if unique_position_rows:
        combined_parts.append("--- Position Rows (All Pages) ---")
        combined_parts.append("\n".join(unique_position_rows))
    if request_ref_block:
        combined_parts.append("--- Request / Inquiry No Section ---")
        combined_parts.append("\n".join(request_ref_block))
    if deadline_block:
        combined_parts.append("--- Offer Deadline Section ---")
        combined_parts.append("\n".join(deadline_block))
    if validity_block:
        combined_parts.append("--- Validity Period Section ---")
        combined_parts.append("\n".join(validity_block))
    if liefertermin_block:
        combined_parts.append("--- Delivery Date Section ---")
        combined_parts.append("\n".join(liefertermin_block))
    if delivery_block:
        combined_parts.append("--- Delivery Address Section ---")
        combined_parts.append("\n".join(delivery_block))

    first_item_line = cleaned[item_idx] if item_idx < len(cleaned) else ""
    return "\n".join(combined_parts), first_item_line

def _call_llm(openai_client: Any, deployment: str, prompt: str) -> dict[str, Any]:
    """Call the OpenAI chat completion endpoint and return the parsed JSON payload.

    Raises:
        RuntimeError: If the API call fails.
        ValueError: If the response does not contain choices or valid JSON.
    """
    try:
        response = openai_client.chat.completions.create(
            model=deployment,
            messages=[{"role": "user", "content": prompt}],
            max_completion_tokens=5000,
        )

        # response = openai_client.responses.create(
        #     model="gpt-5.4",
        #     input=[{"role": "user", "content": prompt}],
        #     max_output_tokens=8000
        # )
    except Exception as exc:
        LOGGER.exception("LLM call failed for deployment: %s = %s", deployment,exc)
        # raise RuntimeError(f"LLM call failed for deployment: {deployment}{exc}") from exc

    if not response.choices[0].message.content: #response.output_text:
        raise ValueError("No choices returned from LLM")

    content =  response.choices[0].message.content #response.output_text
    try:
        return json.loads(content) if content else {}
    except json.JSONDecodeError as exc:
        LOGGER.exception("Failed to decode LLM response as JSON")
        raise ValueError("Invalid JSON payload in LLM response")

def extract_fields_from_attchments(
    openai_client: Any,
    deployment: str,
    source_text: str,
) -> tuple[dict[str, Any], str]:
    relevant_text, _ = preprocess_attachment_text(source_text)
    # Load prompt from external file
    prompt_file = os.path.join(os.path.dirname(__file__), "..", "prompts", "attachment_prompt.txt")
    with open(prompt_file, "r", encoding="utf-8") as f:
        prompt_template = f.read()
    
    prompt = prompt_template.format(relevant_text=relevant_text)
    extracted = _call_llm(openai_client, deployment, prompt)
    if not extracted:
        raise ValueError("Empty LLM response")

    return extracted, relevant_text

def extract_fields_from_email_body(
    openai_client: Any,
    deployment: str,
    source_text: str,
) -> dict[str, Any]:
    """Extract material numbers from plain text and return extracted-data style output."""
    # Load prompt from external file
    prompt_file = os.path.join(os.path.dirname(__file__), "..", "prompts", "metadata_prompt.txt")
    with open(prompt_file, "r", encoding="utf-8") as f:
        prompt_template = f.read()
    
    prompt = prompt_template.format(source_text=source_text)
    extracted = _call_llm(openai_client, deployment, prompt)
    return extracted
