import argparse
import logging
from datetime import datetime, timezone
from importlib import metadata

from .harvester_oaipmh import run_harvester_oaipmh
from harvester.harvester_finbif import run_harvester_finbif
from harvester.harvester_mdposit import run_harvester_mdposit
from harvester.harvester_empiar import run_harvester_empiar
from harvester.harvester_nfdi4earth import run_harvester_nfdi4earth
from .db_api_functions import start_harvest_run, close_harvest_run, get_open_run_ids, close_client
from .logging import setup_logging
from .settings import HarvesterSettings, set_settings


logger = logging.getLogger(__name__)


def run_harvest(
    harvest_url: str,
    settings: HarvesterSettings | None = None,
    setup_logs: bool = True,
) -> bool:
    """
    Run a complete harvest for one repository endpoint, with one harvest run per set.

    The warehouse API creates one harvest run per set of the endpoint (endpoints
    without sets get a single run); every run is harvested and closed separately.

    :param harvest_url: base URL of the repository harvesting endpoint
    :param settings: settings for this harvest, e.g. HarvesterSettings(WAREHOUSE_API_URL=...).
                     Defaults to the environment profile (ENVIRONMENT / .env / defaults)
    :param setup_logs: set to False to keep the logging config of the calling application
    :return: True if all harvest runs completed successfully
    """
    set_settings(settings)
    if setup_logs:
        setup_logging()

    try:
        harvester_version = metadata.version("metadata-harvester")
    except metadata.PackageNotFoundError:
        harvester_version = "unknown"
    logger.info("Metadata harvester version: %s", harvester_version)

    harvest_success = True

    try:
        # start new harvest runs (one per set of the endpoint)
        start_time = datetime.now(timezone.utc).isoformat(timespec='seconds')
        run_infos = start_harvest_run(harvest_url)
        # if there is no response, try to find open harvest runs and close them
        if run_infos is None:
            logger.error("Failed to start harvest run, checking for existing open runs...")
            open_run_ids = get_open_run_ids(harvest_url)
            if open_run_ids:
                # if there are open runs for that endpoint, close them as failed and start again
                end_time = datetime.now(timezone.utc).isoformat(timespec='seconds')
                for open_run_id in open_run_ids:
                    logger.warning("Closing existing open harvest run %s as failed", open_run_id)
                    close_harvest_run_payload = {
                        "id": open_run_id,
                        "success": False,
                        "started_at": start_time,  # this will overwrite the started_at date that is already in the DB, but API requires this field
                        "completed_at": end_time
                        }
                    close_harvest_run(close_harvest_run_payload)
                logger.info("Retry to start new harvest runs...")
                run_infos = start_harvest_run(harvest_url)
                if run_infos is None:
                    logger.error("Cannot start new harvest runs. Quitting harvester.")
                    return False
            else:
                logger.error("No open runs found. Quitting harvester.")
                return False

        # harvest and close each run (each run covers a single set,
        # or the whole endpoint if it has no sets)
        for run_info in run_infos:
            harvest_run_id = run_info.get("id")
            run_set = run_info.get("set")
            run_success = False
            run_start_time = datetime.now(timezone.utc).isoformat(timespec='seconds')

            try:
                config = run_info.get("endpoint_config")
                if not config:
                    raise ValueError("Missing endpoint_config in API response")

                harvesting_protocol = config.get("protocol")

                if harvesting_protocol == "OAI-PMH":
                    run_success = run_harvester_oaipmh(run_info)
                elif harvesting_protocol == "FINBIF_API":
                    run_success = run_harvester_finbif(run_info)
                elif harvesting_protocol == "MDPOSIT_API":
                    run_success = run_harvester_mdposit(run_info)
                elif harvesting_protocol == "EMPIAR_API":
                    run_success = run_harvester_empiar(run_info)
                elif harvesting_protocol == "NFDI4EARTH_API":
                    run_success = run_harvester_nfdi4earth(run_info)
                else:
                    raise ValueError(f"Unsupported protocol: {harvesting_protocol}")

            except Exception as e:
                logger.exception("Harvest run %s (set %s) encountered an error: %s", harvest_run_id, run_set, e)
                run_success = False

            finally:
                if harvest_run_id:
                    run_end_time = datetime.now(timezone.utc).isoformat(timespec='seconds')
                    close_harvest_run_payload = {
                        "id": harvest_run_id,
                        "success": run_success,
                        "started_at": run_start_time,
                        "completed_at": run_end_time,
                    }
                    close_harvest_run(close_harvest_run_payload)

            if run_success:
                logger.info("Harvest run %s (set %s) finished successfully", harvest_run_id, run_set)
            else:
                logger.error("Harvest run %s (set %s) failed", harvest_run_id, run_set)

            harvest_success = harvest_success and run_success

    except Exception as e:
        logger.exception("Harvest encountered an error: %s", e)
        harvest_success = False


    finally:
        close_client()

    return harvest_success


def main() -> int:
    """CLI entry point: harvest the endpoint given as argument."""
    parser = argparse.ArgumentParser(description="Metadata Harvester")
    parser.add_argument("harvest_url", help="Repository harvesting endpoint")
    args = parser.parse_args()

    return 0 if run_harvest(args.harvest_url) else 1