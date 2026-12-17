import unittest
from unittest.mock import Mock, patch

from harvester.main import run_harvest
from harvester.settings import HarvesterSettings

TEST_SETTINGS = HarvesterSettings(WAREHOUSE_API_URL="http://warehouse.test", LOG_LEVEL="WARNING")


def _run_info(run_id: str, set_name: str | None = None) -> dict:
    """One harvest run as returned by POST /harvest_run, harvesting a single set."""
    return {
        "id": run_id,
        "set": set_name,
        "from_date": None,
        "until_date": "2026-01-01T00:00:00.000000+0000",
        "endpoint_config": {
            "name": "TEST",
            "code": "TEST",
            "harvest_url": "http://example.com/oai",
            "protocol": "OAI-PMH",
            "harvest_params": {
                "metadata_prefix": "oai_dc",
                "set": [set_name] if set_name is not None else None,
            },
        },
    }


class TestRunHarvestPerSet(unittest.TestCase):
    """run_harvest creates one harvest run per set and harvests and closes each run separately."""

    @patch("harvester.main.close_harvest_run")
    @patch("harvester.main.run_harvester_oaipmh")
    @patch("harvester.main.start_harvest_run")
    def test_one_harvest_run_per_set(self, mock_start, mock_oaipmh, mock_close):
        mock_start.return_value = [_run_info("run-1", "set-a"), _run_info("run-2", "set-b")]
        mock_oaipmh.return_value = True

        success = run_harvest(
            "http://example.com/oai", settings=TEST_SETTINGS, setup_logs=False
        )

        self.assertTrue(success)
        # one harvest per set, each with its own run info
        self.assertEqual(mock_oaipmh.call_count, 2)
        harvested_run_ids = [call.args[0]["id"] for call in mock_oaipmh.call_args_list]
        self.assertEqual(harvested_run_ids, ["run-1", "run-2"])

        # each run is closed with its own id and success status
        self.assertEqual(mock_close.call_count, 2)
        closed_ids = [call.args[0]["id"] for call in mock_close.call_args_list]
        self.assertEqual(closed_ids, ["run-1", "run-2"])
        self.assertTrue(all(call.args[0]["success"] for call in mock_close.call_args_list))

    @patch("harvester.main.close_harvest_run")
    @patch("harvester.main.run_harvester_oaipmh")
    @patch("harvester.main.start_harvest_run")
    def test_endpoint_without_sets_gets_single_run(self, mock_start, mock_oaipmh, mock_close):
        mock_start.return_value = [_run_info("run-1")]
        mock_oaipmh.return_value = True

        success = run_harvest(
            "http://example.com/oai", settings=TEST_SETTINGS, setup_logs=False
        )

        self.assertTrue(success)
        self.assertEqual(mock_oaipmh.call_count, 1)
        self.assertEqual(mock_close.call_count, 1)

    @patch("harvester.main.close_harvest_run")
    @patch("harvester.main.run_harvester_oaipmh")
    @patch("harvester.main.start_harvest_run")
    def test_failed_set_fails_only_its_own_run(self, mock_start, mock_oaipmh, mock_close):
        mock_start.return_value = [_run_info("run-1", "set-a"), _run_info("run-2", "set-b")]
        mock_oaipmh.side_effect = [False, True]  # the first set fails

        success = run_harvest(
            "http://example.com/oai", settings=TEST_SETTINGS, setup_logs=False
        )

        # the overall harvest fails, but both runs are closed individually
        self.assertFalse(success)
        self.assertEqual(mock_oaipmh.call_count, 2)
        closed = {call.args[0]["id"]: call.args[0]["success"] for call in mock_close.call_args_list}
        self.assertEqual(closed, {"run-1": False, "run-2": True})

    @patch("harvester.main.close_harvest_run")
    @patch("harvester.main.run_harvester_oaipmh")
    @patch("harvester.main.start_harvest_run")
    def test_crashing_set_does_not_stop_the_other_sets(self, mock_start, mock_oaipmh, mock_close):
        mock_start.return_value = [_run_info("run-1", "set-a"), _run_info("run-2", "set-b")]
        mock_oaipmh.side_effect = [RuntimeError("boom"), True]  # the first set crashes

        success = run_harvest(
            "http://example.com/oai", settings=TEST_SETTINGS, setup_logs=False
        )

        self.assertFalse(success)
        # the second set was still harvested and both runs were closed
        self.assertEqual(mock_oaipmh.call_count, 2)
        self.assertEqual(mock_close.call_count, 2)
        closed = {call.args[0]["id"]: call.args[0]["success"] for call in mock_close.call_args_list}
        self.assertEqual(closed, {"run-1": False, "run-2": True})

    @patch("harvester.main.close_harvest_run")
    @patch("harvester.main.run_harvester_oaipmh")
    @patch("harvester.main.get_open_run_ids")
    @patch("harvester.main.start_harvest_run")
    def test_open_runs_are_closed_before_retry(self, mock_start, mock_open_run_ids, mock_oaipmh, mock_close):
        # first start fails (e.g. open runs still exist), retry succeeds
        mock_start.side_effect = [None, [_run_info("run-1")]]
        mock_open_run_ids.return_value = ["open-1", "open-2"]
        mock_oaipmh.return_value = True

        success = run_harvest(
            "http://example.com/oai", settings=TEST_SETTINGS, setup_logs=False
        )

        self.assertTrue(success)
        self.assertEqual(mock_start.call_count, 2)

        # all stale open runs were closed as failed...
        stale_closes = [
            call.args[0]
            for call in mock_close.call_args_list
            if call.args[0]["id"] in ("open-1", "open-2")
        ]
        self.assertEqual(len(stale_closes), 2)
        self.assertTrue(all(not payload["success"] for payload in stale_closes))
        # ...and the new run was closed as successful
        new_closes = [call.args[0] for call in mock_close.call_args_list if call.args[0]["id"] == "run-1"]
        self.assertEqual(len(new_closes), 1)
        self.assertTrue(new_closes[0]["success"])


if __name__ == "__main__":
    unittest.main()