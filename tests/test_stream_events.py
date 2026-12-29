import json
import unittest

from src.stream_layer.event_contract import (
    build_energinet_event,
    build_weather_event,
)


class EventContractTests(unittest.TestCase):

    def setUp(self):
        self.price_record = {
            "TimeUTC": "2026-12-28T10:00:00",
            "PriceArea": "DK1",
            "DayAheadPriceEUR": -5.0,
            "DayAheadPriceDKK": -37.5,
        }

    def test_duplicate_identity(self):
        first = build_energinet_event(
            "DayAheadPrices", self.price_record
        )

        second = build_energinet_event(
            "DayAheadPrices", self.price_record
        )

        self.assertEqual(
            first["event_id"], second["event_id"]
        )

        self.assertEqual(
            first["record_key"], second["record_key"]
        )

    def test_record_revision(self):
        updated_record = {
            **self.price_record,
            "DayAheadPriceEUR": -4.0,
        }

        original = build_energinet_event(
            "DayAheadPrices", self.price_record
        )

        updated = build_energinet_event(
            "DayAheadPrices", updated_record
        )

        self.assertEqual(
            original["record_key"], updated["record_key"]
        )

        self.assertNotEqual(
            original["event_id"], updated["event_id"]
        )

    def test_utc_timestamp_and_negative_price(self):
        event = build_energinet_event(
            "DayAheadPrices", self.price_record
        )

        self.assertEqual(
            event["event_time"],
            "2026-12-28T10:00:00+00:00",
        )

        self.assertEqual(
            event["payload"]["DayAheadPriceEUR"], -5.0
        )

        self.assertEqual(event["schema_version"], 1)

    def test_weather_event(self):
        feature = {
            "type": "Feature",
            "properties": {
                "stationId": "06120",
                "parameterId": "wind_speed_past1h",
                "observed": "2026-12-28T11:00:00Z",
                "value": 8.75,
            },
        }

        event = build_weather_event(feature)

        self.assertEqual(event["source"], "dmi")
        self.assertEqual(event["price_area"], "DK1")
        self.assertEqual(event["station_id"], "06120")
        self.assertEqual(event["payload"], feature)

        self.assertEqual(
            event["event_time"],
            "2026-12-28T11:00:00+00:00",
        )

        json.dumps(event, allow_nan=False)


if __name__ == "__main__":
    unittest.main()