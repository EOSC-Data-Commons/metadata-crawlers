import unittest
from unittest.mock import Mock, patch

from harvester.db_api_functions import get_open_run_ids, start_harvest_run
from harvester.settings import HarvesterSettings, set_settings

TEST_SETTINGS = HarvesterSettings(WAREHOUSE_API_URL="http://warehouse.test", LOG_LEVEL="WARNING")

HARVEST_URL = "http://example.com/oai"


def _run_payload(run_id, set_name=None):
    """A single harvest run as returned by the warehouse."""
    return {
        "id": run_id,
        "set": set_name,
        "from_date": None,
        "until_date": "2026-01-01T00:00:00.000000+0000",
        "endpoint_config": {
            "name": "TEST",
            "code": "TEST",
            "harvest_url": HARVEST_URL,
            "protocol": "OAI-PMH",
            "harvest_params": {
                "metadata_prefix": "oai_dc",
                "set": [set_name] if set_name is not None else None,
            },
        },
    }


class TestStartHarvestRun(unittest.TestCase):
    def setUp(self):
        set_settings(TEST_SETTINGS)

    def tearDown(self):
        set_settings(None)

    def _mock_client(self, json_body):
        mock_response = Mock()
        mock_response.json.return_value = json_body
        mock_client = Mock()
        mock_client.post.return_value = mock_response
        return mock_client

    @patch("harvester.db_api_functions.get_client")
    def test_list_response_is_kept(self, mock_get_client):
        # the new warehouse creates one harvest run per set and returns a list
        mock_get_client.return_value = self._mock_client(
            [_run_payload("run-1", "set-a"), _run_payload("run-2", "set-b")]
        )

        run_infos = start_harvest_run(HARVEST_URL)

        self.assertEqual(run_infos, [_run_payload("run-1", "set-a"), _run_payload("run-2", "set-b")])

    @patch("harvester.db_api_functions.get_client")
    def test_single_object_response_is_wrapped_in_list(self, mock_get_client):
        # older warehouse versions return a single harvest run object
        # harvesting all sets together in one run
        mock_get_client.return_value = self._mock_client(_run_payload("run-1"))

        run_infos = start_harvest_run(HARVEST_URL)

        self.assertEqual(run_infos, [_run_payload("run-1")])
        mock_get_client.return_value.post.assert_called_once()

    @patch("harvester.db_api_functions.get_client")
    def test_empty_list_response_returns_none(self, mock_get_client):
        mock_get_client.return_value = self._mock_client([])

        self.assertIsNone(start_harvest_run(HARVEST_URL))

    @patch("harvester.db_api_functions.get_client")
    def test_unexpected_response_shape_returns_none(self, mock_get_client):
        mock_get_client.return_value = self._mock_client("not a harvest run")

        self.assertIsNone(start_harvest_run(HARVEST_URL))


class TestGetOpenRunIds(unittest.TestCase):
    def setUp(self):
        set_settings(TEST_SETTINGS)

    def tearDown(self):
        set_settings(None)

    @patch("harvester.db_api_functions.get_client")
    def test_returns_all_open_runs(self, mock_get_client):
        # one open run per set of the endpoint
        mock_response = Mock()
        mock_response.json.return_value = {
            "harvest_runs": [
                {"id": "run-1", "status": "open", "set": "set-a"},
                {"id": "run-2", "status": "closed", "set": "set-b"},
                {"id": "run-3", "status": "open", "set": "set-c"},
            ]
        }
        mock_client = Mock()
        mock_client.get.return_value = mock_response
        mock_get_client.return_value = mock_client

        self.assertEqual(get_open_run_ids(HARVEST_URL), ["run-1", "run-3"])

    @patch("harvester.db_api_functions.get_client")
    def test_no_runs_returns_empty_list(self, mock_get_client):
        mock_response = Mock()
        mock_response.json.return_value = {"harvest_runs": []}
        mock_client = Mock()
        mock_client.get.return_value = mock_response
        mock_get_client.return_value = mock_client

        self.assertEqual(get_open_run_ids(HARVEST_URL), [])


if __name__ == "__main__":
    unittest.main()