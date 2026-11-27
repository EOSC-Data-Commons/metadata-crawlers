"""Routes for uploading, listing and downloading the target-list files (CSV / Excel) of an endpoint."""

import os
import re

import httpx
from fastapi import APIRouter, Depends, Form, HTTPException, UploadFile
from fastapi.responses import Response
from pydantic import HttpUrl

from repositories.crud import find_by_harvest_url, normalize_url
from repositories.crud_extra import download_target_file, list_target_files, store_target_file
from warehouse import get_client

router = APIRouter()  # LOCAL TEST: auth disabled - restore: dependencies = [Depends(require_role("admin", "submitter"))]

ALLOWED_EXTENSIONS = (".csv", ".xlsx", ".xls")
MAX_UPLOAD_BYTES = 10_000_000


async def current_uploader() -> dict:
    """
    Who is uploading. LOCAL TEST: fixed user - restore: `Depends(require_role("admin", "submitter"))` in the routes.

    Returns:
        dict with "username".
    """
    return {"username": "local-dev"}


def safe_filename(filename: str | None) -> str:
    """
    Reduces an uploaded file name to a harmless one (no folders, no odd characters).

    Args:
        filename: name sent by the browser.

    Returns:
        The cleaned file name.
    """
    name = os.path.basename((filename or "").replace("\\", "/"))
    return re.sub(r"[^A-Za-z0-9._ -]", "_", name).strip() or "upload"


@router.post("/endpoints/target-files", status_code = 201, tags = ["Target files"])
async def upload_target_file(
    base_url: HttpUrl,
    file: UploadFile,
    comment: str | None = Form(default = None),
    client: httpx.AsyncClient = Depends(get_client),
    user: dict = Depends(current_uploader),
):
    """
    Uploads a CSV or Excel list of the datasets you expect from an endpoint. It is stored with
    the endpoint so reviewers can open it later and check whether the endpoint returns the right datasets.

    Args:
        base_url: OAI-PMH base URL of an endpoint already on board.
        file: the .csv, .xlsx or .xls file (max 10 MB).
        comment: optional note for the reviewers (e.g. which column holds the DOIs).
        client: warehouse API client.
        user: the logged-in user.

    Returns:
        The stored file's metadata (id, filename, size, uploader, upload time, comment).
    """
    filename = safe_filename(file.filename)
    if not filename.lower().endswith(ALLOWED_EXTENSIONS):
        raise HTTPException(status_code = 422, detail = f"Only {', '.join(ALLOWED_EXTENSIONS)} files are accepted.")

    content = await file.read(MAX_UPLOAD_BYTES + 1)
    if len(content) > MAX_UPLOAD_BYTES:
        raise HTTPException(status_code = 413, detail = f"File is larger than {MAX_UPLOAD_BYTES // 1_000_000} MB.")
    if not content:
        raise HTTPException(status_code = 422, detail = "The file is empty.")

    endpoint = await find_by_harvest_url(client, normalize_url(str(base_url)))
    if endpoint is None:
        raise HTTPException(status_code = 404, detail = "No endpoint with this URL. Add it with POST /endpoints first.")

    return await store_target_file(
        client, endpoint["id"], filename, content, file.content_type or "application/octet-stream",
        user["username"], comment,
    )


@router.get("/endpoints/target-files", tags = ["Target files"])
async def show_target_files(base_url: HttpUrl, client: httpx.AsyncClient = Depends(get_client)):
    """
    Lists the files uploaded for an endpoint, newest first.

    Args:
        base_url: OAI-PMH base URL of an endpoint already on board.
        client: warehouse API client.

    Returns:
        List of file metadata (id, filename, size, uploader, upload time, comment).
    """
    endpoint = await find_by_harvest_url(client, normalize_url(str(base_url)))
    if endpoint is None:
        raise HTTPException(status_code = 404, detail = "No endpoint with this URL.")
    return await list_target_files(client, endpoint["id"])


@router.get("/endpoints/target-files/{file_id}/download", tags = ["Target files"])
async def download_file(file_id: str, client: httpx.AsyncClient = Depends(get_client)):
    """
    Downloads an uploaded target-list file.

    Args:
        file_id: id from the upload response or from GET /endpoints/target-files.
        client: warehouse API client.

    Returns:
        The file, as it was uploaded.
    """
    try:
        metadata, content = await download_target_file(client, file_id)
    except httpx.HTTPStatusError as error:
        if error.response.status_code == 404:
            raise HTTPException(status_code = 404, detail = "File not found")
        raise
    filename = safe_filename(metadata["filename"])
    return Response(
        content = content,
        media_type = metadata.get("content_type") or "application/octet-stream",
        headers = {"Content-Disposition": f'attachment; filename="{filename}"'},
    )