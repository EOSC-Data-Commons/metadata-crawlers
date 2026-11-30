import httpx
import json
import logging
import os
from typing import Any, Optional
from oaipmh_scythe import Scythe
from lxml import etree as ET
from httpx_retries import Retry, RetryTransport
from harvester.settings import current_settings

# Status codes worth retrying on: rate limiting + transient server errors
RETRYABLE_STATUS_CODES = {422, 429, 500, 502, 503, 504}
 
retry_strategy = Retry(
    total = 8,
    backoff_factor = 0.5,
    status_forcelist = RETRYABLE_STATUS_CODES,
    allowed_methods = {"GET"},
)

_METADATA_CLIENT: Optional[httpx.Client] = None

logger = logging.getLogger(__name__)

user_agent_address = (current_settings().USER_AGENT_ADDRESS or "").strip()

def _metadata_client() -> httpx.Client:
    """Return the shared Metadata HTTP client, creating it if needed."""
    global _METADATA_CLIENT
    if _METADATA_CLIENT is None:
        if user_agent_address:
            _METADATA_CLIENT = httpx.Client(
                transport = RetryTransport(retry = retry_strategy),
                timeout = 30,
                headers = {"User-Agent": f"metadata-crawlers/1 {user_agent_address}"},
            )
        else:
            _METADATA_CLIENT = httpx.Client(
                transport = RetryTransport(retry = retry_strategy),
                timeout = 30,
            )
    return _METADATA_CLIENT


def close_metadata_client() -> None:
    global _METADATA_CLIENT
    if _METADATA_CLIENT is None:
        return
    try:
        _METADATA_CLIENT.close()
    except Exception:
        logger.warning("Failed to close Dataverse client")
    finally:
        _METADATA_CLIENT = None


def fetch_dataverse_json(doi: str, base_url: str, exporter: str | None) -> Optional[str]:
    """
    Fetch additional metadata: dataverse json

    :param doi: record identifier
    :param base_url: dataverse API endpoint
    :param exporter: exporter type
    :return: stringified JSON with additional metadata; returns None on error
    """
    params = {"exporter": exporter, "persistentId": doi}
    try:
        response = _metadata_client().get(base_url, params=params)
        response.raise_for_status()
        return json.dumps(response.json(), indent = 2)
    except httpx.HTTPStatusError as e:
        logger.warning(
            "Failed to fetch Dataverse JSON for %s: HTTP %s",
            doi,
            e.response.status_code,
        )
        return None
    except httpx.RequestError as e:
        logger.error("Network error fetching Dataverse JSON for %s: %s", doi, e)
        return None


def fetch_additional_metadata_hal(record_id: str, base_url: str) -> Optional[str]:
    """
    Fetch file metadata from the HAL Search API for a given HAL record.

    :param record_id: HAL record identifier
    :param base_url: HAL Search API endpoint
    :return: stringified JSON response with additional metadata;
            returns None if the request fails or the record is not found
    """
    # Remove version suffix from the ID because query doesn't accept version suffix
    hal_id_without_version = record_id.split("v")[0]
    params = {
        "q": f"halId_s:{hal_id_without_version}",
        "wt": "json",
        # Request only the fields needed to locate and describe attached files
        "fl": ",".join([
            "halId_s",  # document identifier
            "fileMain_s",  # URL of the primary attached file
            "files_s",  # URLs of all attached files
            "fileType_s",  # file type (e.g. PDF)
            "modifiedDate_tdate",  # last modification date
            "producedDate_tdate",  # production/publication date
            "version_i",  # version number
        ]),
    }

    try:
        response = _metadata_client().get(base_url, params=params)
        response.raise_for_status()
        data = response.json()
        if not data.get("response", {}).get("docs"):
            logger.warning("No HAL records found for %s", record_id)
            return None
        return json.dumps(data, indent=2)

    except httpx.HTTPStatusError as e:
        logger.warning(
            "Failed to fetch HAL JSON for %s: HTTP %s",
            record_id,
            e.response.status_code,
        )
        return None

    except httpx.RequestError as e:
        logger.error(
            "Network error fetching HAL JSON for %s: %s",
            record_id,
            e,
        )
        return None


def fetch_additional_oai(record_id: str, base_url: str, metadata_prefix: str) -> Optional[str]:
    """
    Fetch additional metadata: OAI-PMH

    :param record_id: OAI-PMH record identifier
    :param base_url: OAI-PMH endpoint
    :param metadata_prefix: metadata format
    :return: stringified XML with additional metadata; returns None on error
    """
    try:
        with Scythe(base_url) as client:
            # see harvester_oaipmh.py: override Scythe's default Accept header, some
            # repositories do strict content negotiation and reject it with HTTP 406
            client.client.headers.update({"Accept": "*/*"})
            record = client.get_record(identifier = record_id, metadata_prefix = metadata_prefix)
            return ET.tostring(record.xml, pretty_print=True, encoding="unicode")
    except Exception as e:
        logger.warning("Error fetching %s metadata for %s: %s", metadata_prefix, record_id, e)
        return None


def fetch_additional_metadata_zenodo(record_id: str, base_url: str) -> Optional[str]:
    """
    Fetch additional metadata (files) from a Zenodo record via its API.

    :param record_id: Zenodo record identifier is like "oai:zenodo.org:8435696".
    :param base_url: Base URL of Zenodo additional API for file metadata.
    :return: JSON string of the record's file metadata or None if an error occurs.
    """

    # Zenodo OAI IDs come in the form "oai:zenodo.org:8435696".
    # We need only the numeric part at the end for API calls.
    # split(':') -> ['oai', 'zenodo.org', '8435696']
    # [-1] -> '8435696'
    record_id = record_id.split(":")[-1]

    # Construct the full URL to fetch files for this specific record
    # Example: "https://zenodo.org/api/records/8435696/files"
    url = f"{base_url}/{record_id}/files"

    try:
        response = _metadata_client().get(url)
        response.raise_for_status()
        return json.dumps(response.json(), indent = 2)

    except httpx.HTTPStatusError as e:
        logger.warning(
            "Failed to fetch Zenodo data for %s: HTTP %s",
            record_id,
            e.response.status_code,
        )
        return None

    except httpx.RequestError as e:
        logger.error(
            "Network error fetching Zenodo data for %s: %s",
            record_id,
            str(e),
        )
        return None


def fetch_additional_metadata_dasch(record_id: str, base_url: str) -> Optional[str]:
    """
    Fetch file metadata from the DaSCH metadata API for a given record.

    The DaSCH shortcode and file ID are the last two "/"-separated segments
    of the OAI-PMH identifier, e.g. "ark:/72163/1/0803/HSawn_7cU2iqqkMuAjvyugA"
    -> shortcode "0803", file ID "HSawn_7cU2iqqkMuAjvyugA".

    :param record_id: OAI-PMH record identifier
    :param base_url: DaSCH metadata API base endpoint
    :return: stringified JSON with file metadata; returns None if not found
             or on error
    """
    segments = [s for s in record_id.split("/") if s]
    if len(segments) < 2:
        logger.warning(
            "Cannot parse shortcode/fileId from DaSCH identifier %s", record_id
        )
        return None

    short_code, file_id = segments[-2], segments[-1]
    url = f"{base_url}{short_code}/{file_id}/file"

    try:
        response = _metadata_client().get(url)
        response.raise_for_status()
        return json.dumps(response.json(), indent=2)
    except httpx.HTTPStatusError as e:
        if e.response.status_code == 404:
            logger.info("No DaSCH file metadata available for %s", url)
        else:
            logger.warning(
                "Failed to fetch DaSCH file metadata for %s: HTTP %s",
                record_id,
                e.response.status_code,
            )
        return None
    except httpx.RequestError as e:
        logger.error(
            "Network error fetching DaSCH file metadata for %s: %s", record_id, e
        )
        return None


# Fields kept for every file, regardless of where the record stores it
CERN_FILE_FIELDS = ("size", "checksum", "uri", "version_id")


def _slim_cern_file(file_entry: dict[str, Any]) -> dict[str, Any]:
    """Keep only the important fields of a CERN file entry, omitting missing ones."""
    slim = {
        # "_files" entries only have "key"; index entries have a real "filename"
        "filename": file_entry.get("filename") or file_entry.get("key"),
        **{field: file_entry.get(field) for field in CERN_FILE_FIELDS},
    }
    return {k: v for k, v in slim.items() if v is not None}


def fetch_additional_metadata_cern(record_id: str, base_url: str) -> Optional[str]:
    """
    Fetch file-level metadata from the CERN Open Data REST API.

    Files are collected from the record's "_files" list and from the "files"
    of every entry in "_file_indices". Both can be populated at the same time
    (e.g. data files in an index plus an auxiliary file list in "_files").
    Every file is reduced to the same fields (filename, size, checksum, uri,
    version_id) plus an "origin" tag.

    :param record_id: CERN OAI-PMH identifier, e.g. "oai:cernopendata.cern:87706"
    :param base_url: CERN records API endpoint, e.g. "https://opendata.cern.ch/api/records"
    :return: stringified JSON list of file metadata; returns None if the record
             has no files or on error
    """
    # CERN OAI identifiers come in the form "oai:cernopendata.cern:87706".
    # We need only the numeric part at the end for API calls.
    cern_id = record_id.rsplit(":", 1)[-1]

    # Example: "https://opendata.cern.ch/api/records/87706"
    url = f"{base_url.rstrip('/')}/{cern_id}"

    try:
        response = _metadata_client().get(url, timeout = 60)
        response.raise_for_status()
        data = response.json()
        metadata = data.get("metadata") if isinstance(data, dict) else None

        if not isinstance(metadata, dict):
            logger.warning("No CERN metadata object found for %s", record_id)
            return None

        slim_files = [
            _slim_cern_file(f)
            for f in metadata.get("_files") or []
            if isinstance(f, dict)
        ]
        for file_index in metadata.get("_file_indices") or []:
            if isinstance(file_index, dict):
                slim_files.extend(
                    _slim_cern_file(f)
                    for f in file_index.get("files") or []
                    if isinstance(f, dict)
                )

        if not slim_files:
            logger.warning("No CERN file metadata found for %s", record_id)
            return None

        return json.dumps(slim_files, indent = 2)

    except httpx.HTTPStatusError as e:
        logger.warning(
            "Failed to fetch CERN metadata for %s: HTTP %s",
            record_id,
            e.response.status_code,
        )
        return None

    except httpx.RequestError as e:
        logger.error(
            "Network error fetching CERN metadata for %s: %s",
            record_id,
            e,
        )
        return None

    except ValueError as e:
        logger.warning("Invalid CERN metadata for %s: %s", record_id, e)
        return None