import httpx
import logging
from typing import Optional, Any
from harvester.settings import current_settings
from httpx_retries import Retry, RetryTransport

logger = logging.getLogger(__name__)

# Retry request timeouts (408), rate limiting (429), and transient
# server errors (500, 502, 503, 504).
# Exclude 422 because it indicates a validation or semantic error
# that retrying the same request is unlikely to resolve.
RETRYABLE_STATUS_CODES = {408, 429, 500, 502, 503, 504}

retry_strategy = Retry(
    # Allow up to 5 retries to recover from temporary failures.
    total = 5,

    # Exponentially increase the delay between retries.
    backoff_factor = 1.0,

    # Limit the waiting time to 5 minutes per retry.
    max_backoff_wait = 300.0,

    # Respect server-provided retry delays, particularly for rate limiting,
    # subject to the maximum backoff wait.
    respect_retry_after_header = True,

    # Retry only HTTP status codes considered potentially transient.
    status_forcelist = RETRYABLE_STATUS_CODES,

    # POST retries are acceptable because duplicate events and 
    # duplicate harvest runs are tolerated
    # and only completed harvest runs advance the harvesting date.
    allowed_methods = {"GET", "PUT", "POST"},
)

_CLIENT: Optional[httpx.Client] = None


def get_client() -> httpx.Client:
    """Return the shared HTTP client, creating it if needed."""
    global _CLIENT
    if _CLIENT is None:
        address = (current_settings().USER_AGENT_ADDRESS or "").strip()
        _CLIENT = httpx.Client(
            transport = RetryTransport(retry = retry_strategy),
            timeout = httpx.Timeout(30, connect = 10),
            headers = {"User-Agent": f"metadata-crawlers/1 {address}".strip()},
        )
    return _CLIENT



def close_client() -> None:
    global _CLIENT
    if _CLIENT is None:
        return
    try:
        _CLIENT.close()
    except Exception:
        logger.warning("Failed to close client")
    finally:
        _CLIENT = None



def _warehouse_url(route: str) -> str:
    """Build a warehouse API route URL, tolerating a trailing slash on the base URL."""
    return f"{current_settings().WAREHOUSE_API_URL.rstrip('/')}/{route}"



def start_harvest_run(harvest_url: str) -> Optional[dict[str, Any]]:
    """
    POST /harvest_run to create a new harvest run.

    :param harvest_url: endpoint for harvesting
    :return: JSON response (dict) containing 'harvest_run_id', optionally 'last_harvest_date', and endpoint config; returns None on error.
    """
    payload = {"harvest_url": harvest_url}
    try:
        response = get_client().post(_warehouse_url("harvest_run"), json=payload)
        response.raise_for_status()
        run_info: dict[str, Any] = response.json()
        logger.info("Started harvest run id=%s.", run_info.get("id"))
        return run_info
    except httpx.HTTPError as e:
        logger.error("Failed to start harvest run for %s: %s", harvest_url, e)
        return None



def get_open_run_id(harvest_url: str) -> Optional[str]:
    """
    GET /harvest_run to fetch an open harvest run ID if it exists.

    :param harvest_url: endpoint for harvesting
    :return: run ID if status is 'open', otherwise None
    """
    params = {"harvest_url": harvest_url}
    try:
        response = get_client().get(_warehouse_url("harvest_run"), params=params)
        response.raise_for_status()

        response_json: dict[str, Any] = response.json()
        runs = response_json.get("harvest_runs", [])

        if not runs:
            return None

        run = runs[0]

        if run.get("status") == "open":
            run_id =  run.get("id")
            return str(run_id) if run_id is not None else None

        return None

    except httpx.HTTPStatusError as e:
        logger.error("HTTP error while checking open harvest run for %s: %s", harvest_url, e.response.text)
        return None

    except httpx.RequestError as e:
        logger.error("Network error while checking open harvest run for %s: %s", harvest_url, e)
        return None



def close_harvest_run(payload: dict[str, Any]) -> None:
    """
    PUT /harvest_run to close the harvest run.

    :param payload: payload for API post request to close the harvest run
    """
    run_id = payload.get("id")
    try:
        response = get_client().put(_warehouse_url("harvest_run"), json=payload)
        response.raise_for_status()
        logger.info(
            "Closed harvest run %s — started %s, finished %s",
            run_id,
            payload.get("started_at"),
            payload.get("completed_at"),
        )
    except httpx.RequestError as e:
        logger.error("Failed to close harvest run %s: %s", run_id, e)



def send_harvest_event(event_payload: dict[str, Any]) -> bool:
    """
    Send event_payload to API.

    :param event_payload: dictionary containing event data for harvest_event route
    :return logical: True if the payload has been sent to API successfully
    """
    try:
        response = get_client().post(_warehouse_url("harvest_event"), json=event_payload)
        response.raise_for_status()
        return True
    except httpx.HTTPStatusError as e:
        logger.error("Failed to send record %s to API: HTTP status error %s: %s", event_payload.get("record_identifier"), e, e.response.text)
        return False
    except httpx.RequestError as e:
        logger.error("Failed to send record %s to API: Request error %s", event_payload.get("record_identifier"), e)
        return False