"""Warehouse API calls for field mappings and uploaded target files (extends crud.py)."""

import httpx

from repositories.crud import request_json


async def save_field_mapping(client: httpx.AsyncClient, endpoint: dict, mapping: dict) -> dict:
    """
    Stores a field mapping inside the endpoint's harvest_params.

    A changed mapping changes what the pipeline would ingest, so an approved endpoint goes back
    to waiting (is_active NULL) and has to be approved again.

    Args:
        client: warehouse API client.
        endpoint: the endpoint dict (as returned by find_by_harvest_url).
        mapping: DataCite target -> {"source": ...} or {"value": ...}.

    Returns:
        The updated endpoint as a dict.
    """
    changes: dict = {"harvest_params": {**(endpoint["harvest_params"] or {}), "field_mapping": mapping}}
    if endpoint["is_active"] is True:
        changes["is_active"] = None
        changes["description"] = f"Field mapping changed, waiting for review again. {endpoint.get('description') or ''}".strip()
    return await request_json(client, "PATCH", f"/endpoints/{endpoint['id']}", json = changes)


async def store_target_file(
    client: httpx.AsyncClient, endpoint_id: str, filename: str, content: bytes, content_type: str,
    uploaded_by: str, comment: str | None,
) -> dict:
    """
    Uploads a target-list file to the warehouse, which keeps it in the database.

    Args:
        client: warehouse API client.
        endpoint_id: id of the endpoint the file belongs to.
        filename: original file name.
        content: the file's bytes.
        content_type: MIME type reported by the browser.
        uploaded_by: username of the uploader.
        comment: optional note for the reviewers.

    Returns:
        The stored file's metadata (id, filename, size_bytes, uploaded_by, uploaded_at, comment).
    """
    response = await client.post(
        "/endpoint-files",
        data = {"endpoint_id": endpoint_id, "uploaded_by": uploaded_by, "comment": comment or ""},
        files = {"file": (filename, content, content_type)},
    )
    response.raise_for_status()
    return response.json()


async def list_target_files(client: httpx.AsyncClient, endpoint_id: str) -> list[dict]:
    """
    Lists the metadata of the files uploaded for an endpoint, newest first.

    Args:
        client: warehouse API client.
        endpoint_id: id of the endpoint.

    Returns:
        List of file metadata dicts (without the file content).
    """
    files = await request_json(client, "GET", "/endpoint-files", params = {"endpoint_id": endpoint_id})
    return sorted(files, key = lambda file: file["uploaded_at"], reverse = True)


async def download_target_file(client: httpx.AsyncClient, file_id: str) -> tuple[dict, bytes]:
    """
    Loads one uploaded file with its metadata.

    Args:
        client: warehouse API client.
        file_id: id of the stored file.

    Returns:
        (metadata dict, file bytes).
    """
    metadata = await request_json(client, "GET", f"/endpoint-files/{file_id}")
    response = await client.get(f"/endpoint-files/{file_id}/content")
    response.raise_for_status()
    return metadata, response.content