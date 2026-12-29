import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from src.batch_layer import historical_ingestion as batch
from src.input_layer.dmi import client as dmi
from src.input_layer.energinet import client as energy
from src.common import http_client


class IngestionTests(unittest.TestCase):
    def test_offsets_and_filter(self):
        pages = [{"records": [{"i": 1}, {"i": 2}]}, {"records": [{"i": 3}]}]
        with patch.object(energy, "get_json", side_effect=pages) as get:
            rows = list(
                energy.iter_records(
                    energy.CONFIG["prices"], "a", "b", "DK1", page_size=2
                )
            )
        self.assertEqual(len(rows), 3)
        self.assertEqual(get.call_args.args[1]["offset"], 2)
        self.assertEqual(
            json.loads(get.call_args.args[1]["filter"]), {"PriceArea": ["DK1"]}
        )

    def test_dmi_cursor(self):
        url = dmi.BASE_URL + "/collections/observation/items?cursor=abc"
        pages = [
            {"features": [{"id": 1}], "links": [{"rel": "next", "href": url}]},
            {"features": [{"id": 2}]},
        ]
        with patch.object(dmi, "get_json", side_effect=pages) as get:
            df = dmi.fetch_observations("a", "b", "temp_mean_past1h", "06120")
        self.assertEqual(df.id.tolist(), [1, 2])
        get.assert_called_with(url, None)

    def test_stop_loop(self):
        page = {"features": [], "links": [{"rel": "next", "href": "?cursor=abc"}]}
        with patch.object(dmi, "get_json", return_value=page):
            with self.assertRaises(ValueError):
                list(dmi.iter_features("observation", {}))

    def test_notebook_dataframes(self):
        with patch.object(energy, "get_json", return_value={"records": [{"x": 1}]}):
            for fn in (
                energy.fetch_day_ahead_prices,
                energy.fetch_production_consumption,
                energy.fetch_realtime_production,
            ):
                self.assertEqual(fn("a", "b", "DK1").x.tolist(), [1])
        with patch.object(
            dmi, "get_json", return_value={"features": [{"properties": {"x": 1}}]}
        ):
            self.assertEqual(dmi.fetch_stations()["properties.x"].tolist(), [1])

    def test_batch_format(self):
        with (
            tempfile.TemporaryDirectory() as folder,
            patch.object(batch, "RAW_DIR", Path(folder)),
            patch.object(energy, "get_json", return_value={"records": [{"x": 1}]}),
            patch.object(dmi, "get_json", return_value={"features": [{"id": "test"}]}),
        ):
            batch.main()
            files = list(Path(folder).glob("*.json"))
            self.assertEqual(len(files), 8)
            for path in files:
                data = json.loads(path.read_text())
                self.assertTrue(
                    data["features" if path.name.startswith("dmi_") else "records"]
                )

    def test_http_failure(self):
        with patch.object(http_client.session, "get") as get:
            get.return_value.raise_for_status.side_effect = (
                http_client.requests.HTTPError()
            )
            with self.assertRaises(http_client.requests.HTTPError):
                http_client.get_json("https://example.org")
            get.return_value.json.assert_not_called()