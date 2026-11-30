# Repository for metadata crawlers

This repository contains a Python package for metadata crawling and ingestion.
Currently, it supports harvesting metadata via the OAI-PMH protocol, using the oaipmh-scythe Python client library, and a specialized harvester for FinBIF repository.
The package is containerized with Docker and can be run locally or deployed as part of a larger metadata ingestion system.
This is work in progress and will be extended with additional harvesting methods in the future.

## Overview

The crawler is designed as a modular Python package.
It performs the following tasks:

1. Starts a new harvest run in the database via an API call to /harvest_run.
2. Retrieves configuration info for the given repository endpoint.
3. Determines the harvesting protocol (currently only OAI-PMH and FinBIF API are supported) and executes the appropriate harvesting module.
4. Sends harvested metadata to the database via an API call to /harvest_event.
5. Closes the harvest run with a success or failure status.
6. Logs all stages of the workflow to both console and rotating log files.

## Architecture

The package consists of the following components:

- main.py - entry point that namages harvest runs, fetches config info and runs the appropriate harvesting module
- db_api_functions.py - contains functions used to communicate with the database API
- harvester_oaipmh.py - harvesting module for repositories that expose metadata via OAI-PMH
- harvester_finbif.py - harvesting module for FinBIF repository
- dc_to_datacite.xsl - XSLT stylesheet that transforms metadata format from Dublin Core to DataCite format
- ddi_to_datacite.xsl - XSLT stylesheet that transforms metadata format from DDI to DataCite format
- logging.py - logging config function
- settings.py - handles settings for different environments

## Requirements

- [Python](https://www.python.org/downloads/) >= 3.12
- Install `uv`, see [docs](https://docs.astral.sh/uv/getting-started/installation/)
- Dependencies are listed in `pyproject.toml`,
  install with `uv sync --locked --all-extras --group dev` for local development

## Environment configuration

The harvester uses Pydantic settings for all configuration.
All configuration values come from:

1. Docker environment variables (if running inside Docker)
2. A local .env file (if running on your machine)
3. Internal defaults in settings.py

You must create a .env file before running the harvester locally.

To do this:
copy the example file `cp .env.example .env`
and fill in the required values:

```
ENVIRONMENT=local
WAREHOUSE_API_URL=http://localhost:8000
USER_AGENT_ADDRESS=admin@example.org
```

- `ENVIRONMENT` chooses a configuration profile (local, dev, staging, production)
- `WAREHOUSE_API_URL` must point to the Warehouse API instance the harvester will send results to.
- `USER_AGENT_ADDRESS` (optional) e-mail address added to the crawler's user-agent, see [User-agent configuration](#user-agent-configuration).

For Docker execution, the `WAREHOUSE_API_URL` can be set in `docker-compose.yml`.

### User-agent configuration

The crawler can identify itself to the repositories it harvests by sending a custom
`User-Agent` header. This lets repository operators see who is making the requests and
contact you if there is a problem (for example, if the crawler is too fast), instead of
blocking it.

The user-agent consists of the crawler name and the e-mail address defined in the
`USER_AGENT_ADDRESS` environment variable:

```
metadata-crawlers/1 <USER_AGENT_ADDRESS>
```

For example, with this line in `.env` (or set as a Docker environment variable):

```
USER_AGENT_ADDRESS=admin@example.org
```

the crawler sends:

```
metadata-crawlers/1 admin@example.org
```

The user-agent is applied to:

- OAI-PMH requests (through the `oaipmh-scythe` client)
- requests to the additional metadata APIs (Dataverse, HAL, Zenodo, DaSCH, CERN, ...)

**If `USER_AGENT_ADDRESS` is not defined** (or is empty), no custom user-agent is set and the
crawler works as before, using the default user-agents of the underlying libraries
(`oaipmh-scythe/<version>` for OAI-PMH and `python-httpx/<version>` for the other requests).
Harvesting is not affected, but repository operators will not see who you are, so setting it
is recommended for production runs.

## Install as a Python package

The harvester can be installed straight from GitHub and used as a library:

```sh
pip install git+https://github.com/EOSC-Data-Commons/metadata-crawlers.git
# or with uv
uv add git+https://github.com/EOSC-Data-Commons/metadata-crawlers.git
```

Then invoke the harvesting process from Python with `run_harvest()`, passing a `HarvesterSettings` object instead of relying on a `.env` file:

```python
from harvester import HarvesterSettings, run_harvest

success = run_harvest(
    "https://example.org/oai",  # repository harvesting endpoint
    settings=HarvesterSettings(
        WAREHOUSE_API_URL="http://localhost:8000",
        WAREHOUSE_API_TIMEOUT=30,  # optional, defaults to 30
        LOG_DIR="./logs",          # optional, defaults to ./logs
        LOG_LEVEL="INFO",          # optional, defaults to INFO
    ),
    setup_logs=True,  # optional, set False to keep your own logging config
)
```

Omitting `settings` falls back to the environment profile: the `ENVIRONMENT` variable, the `.env` file, then the defaults in `settings.py`. Unrelated keys in your own `.env` are ignored, so the package is safe to import into an existing project.

Installing the package also provides a `metadata-harvester {repository URL}` command.

## Running Locally

To run the harvester directly on your machine:

1. Ensure `.env` exists in the project root and the required values have been filled
2. Run the following:

```
uv run python -m harvester {repository URL}
```

Replace `{repository URL}` with the actual base URL of the repository you want to harvest.

## Docker Usage

The repository includes a `Dockerfile` and a `docker-compose.yml`.
These can be used to build and run the harvester in an isolated environment.

Build the image:

```
docker compose build
```

Run the harvester once:

```
docker compose run --rm harvester {repository URL}
```

By default, `.env` is loaded in `docker-compose.yml`, but you can replace that with appropriate values for `ENVIRONMENT` and `WAREHOUSE_API_URL`.

## Logs and Output

The harvester does not write harvested metadata to disk.
Instead, all records and harvest run status updates are sent directly to the database API.

Logs include:

- Informational messages about harvesting progress
- Warnings about potentially problematic responses
- Errors indicating failed requests, invalid responses, or failed harvest runs

Logs are saved to:
`logs/harvester.log`

When running in Docker, this log directory can be mounted as a volume to persist logs outside the container.

## Aggregator initial harvest - Zenodo  

The `aggregator_initial_harvest` module contains scripts to setup an initial harvest
of Zenodo metadata from the metadata dump they provide.  
Specific script info is detailed in the [module README](aggregator_initial_harvest/README.md).  

The scripts can be ran with these commands:

```sh
uv run python aggregator_initial_harvest/scripts/01_zenodo_dump_to_s3.py --bucket <bucket> --cleanup-local-dump yes
uv run python aggregator_initial_harvest/scripts/02_fill_iceberg_aggregator_records_zenodo.py --bucket <bucket> --namespace <namespace>
uv run python aggregator_initial_harvest/scripts/03_fill_iceberg_records_to_harvest_zenodo.py --bucket <bucket> --namespace <namespace>
uv run python aggregator_initial_harvest/scripts/04_harvest_zenodo_iceberg.py --bucket <bucket> --namespace <namespace>
```

For runnning with actual values, the expected bucket is "zenodo-metadata-dump" and namespace is "harvest-iceberg":

```sh
uv run python aggregator_initial_harvest/scripts/01_zenodo_dump_to_s3.py --bucket zenodo-metadata-dump --cleanup-local-dump yes
uv run python aggregator_initial_harvest/scripts/02_fill_iceberg_aggregator_records_zenodo.py --bucket zenodo-metadata-dump --namespace harvest-iceberg
uv run python aggregator_initial_harvest/scripts/03_fill_iceberg_records_to_harvest_zenodo.py --bucket zenodo-metadata-dump --namespace harvest-iceberg
uv run python aggregator_initial_harvest/scripts/04_harvest_zenodo_iceberg.py --bucket zenodo-metadata-dump --namespace harvest-iceberg
```

The scripts will make the following changes:
* Create <bucket> on S3 if not already present. Fill it with the contents of the latest Zenodo metadata dump 
    ([obtained from their API](https://developers.zenodo.org/#metadata-dumps))
* Upload the exporter-API info of the chosen dump to <bucket> at `dump_metadata/dump_metadata.json`
* Download the latest Zenodo deleted-records list (`records-deleted.csv.gz`) and delete those records' objects (`zenodo_dump/<record_id>.json`) from <bucket> so no records marked for deletion persist
* Create the Iceberg <namespace> if not present
* Drop and recreate the <namespace>.aggregator_records table and fill it with all records in S3
* Drop and recreate the <namespace>.records_to_harvest table and fill it with filtered records (only resource_type 
    = "dataset"). These records include Datacite JSON and Additional_metadata JSON needed for harvest_events
* Start a harvest run in the warehouse for the Zenodo exporter endpoint (until date = the dump's creation date, read from `dump_metadata/dump_metadata.json`) and send every `records_to_harvest` row as a `harvest_event`

### Scripts configuration

Besides the `.env` values used by the harvester, these scripts read:

- `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_ENDPOINT` -- S3 credentials for the dump bucket
- `ICEBERG_REST_CATALOG` -- URL of the Iceberg REST catalog server
- `REQUESTER_EMAIL` -- e-mail identifying the requester in the Zenodo User-Agent header

## Future Extensions

Future versions of this package will support additional crawling protocols.

## License

This project is licensed under the Apache License 2.0.
See the LICENSE file for details.

This project uses the [oaipmh-scythe](https://github.com/afuetterer/oaipmh-scythe) Python client,
which is distributed under the BSD license.
The BSD license is a permissive open source license that allows use, modification, and distribution.
For full license details, see the [oaipmh-scythe license](https://github.com/afuetterer/oaipmh-scythe/blob/master/LICENSE).
