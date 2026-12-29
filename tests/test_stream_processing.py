import json
import tomllib
import unittest

from datetime import datetime, timezone

from pyspark.sql import SparkSession

from src.stream_layer.processing.normalization import (
    parse_and_validate
)
from src.stream_layer.processing.transforms import (
    process_events
)


class StreamProcessingTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("BDDST-Stream-Tests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", 2)
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )

        with open("config/ingestion.toml", "rb") as file:
            cls.ingestion = tomllib.load(file)

        with open("config/kafka/streaming.toml", "rb") as file:
            cls.config = tomllib.load(file)["processing"]

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def make_frame(self, events):

        rows = [
            (
                event["record_key"],
                json.dumps(event),
                "test.raw",
                0,
                index,
                datetime.now(timezone.utc)
            )
            for index, event in enumerate(events)
        ]

        return self.spark.createDataFrame(
            rows,
            """
            kafka_key STRING,
            raw_value STRING,
            kafka_topic STRING,
            kafka_partition INT,
            kafka_offset LONG,
            kafka_timestamp TIMESTAMP
            """
        )

    def price_event(self):

        return {
            "schema_version": 1,
            "event_id": "price-v1",
            "record_key": "price-DK1-12:00",
            "source": "energinet",
            "dataset": "DayAheadPrices",
            "price_area": "DK1",
            "station_id": None,
            "parameter_id": None,
            "event_time": "2026-12-28T12:00:00Z",
            "ingested_at": "2026-12-27T13:00:00Z",
            "payload": {
                "PriceArea": "DK1",
                "TimeUTC": "2026-12-28T12:00:00",
                "DayAheadPriceEUR": -10.0,
                "DayAheadPriceDKK": -75.0,
            }
        }

    def weather_event(self, parameter, value, event_id):

        return {
            "schema_version": 1,
            "event_id": event_id,
            "record_key": f"weather-DK1-{parameter}-11:00",
            "source": "dmi",
            "dataset": "metObs.observation",
            "price_area": "DK1",
            "station_id": "06120",
            "parameter_id": parameter,
            "event_time": "2026-12-28T11:00:00Z",
            "ingested_at": "2026-12-28T11:05:00Z",
            "payload": {
                "id": event_id,
                "properties": {
                    "stationId": "06120",
                    "parameterId": parameter,
                    "observed": "2026-12-28T11:00:00Z",
                    "created": "2026-12-28T11:01:00Z",
                    "value": value
                }
            }
        }

    def test_negative_price(self):

        df = self.make_frame([self.price_event()])

        normalized = parse_and_validate(
            df, "prices", self.ingestion
        )

        processed = process_events(
            normalized, "prices", self.config
        )

        rows = processed.collect()

        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["price_dkk"], -75.0)

    def test_duplicate_price(self):

        event = self.price_event()

        df = self.make_frame([event, event])

        normalized = parse_and_validate(
            df, "prices", self.ingestion
        )

        processed = process_events(
            normalized, "prices", self.config
        )

        self.assertEqual(processed.count(), 1)

    def test_invalid_price_area(self):

        event = self.price_event()
        event["price_area"] = "INVALID"

        df = self.make_frame([event])

        normalized = parse_and_validate(
            df, "prices", self.ingestion
        )

        result = normalized.collect()[0]

        self.assertEqual(
            result["validation_error"],
            "invalid_price_area"
        )

    def test_weather_aggregation(self):

        events = [
            self.weather_event(
                "temp_mean_past1h", 0.8, "temp-v1"
            ),
            self.weather_event(
                "wind_speed_past1h", 1.54, "wind-v1"
            ),
        ]

        df = self.make_frame(events)

        normalized = parse_and_validate(
            df, "weather", self.ingestion
        )

        processed = process_events(
            normalized, "weather", self.config
        )

        rows = processed.collect()

        self.assertEqual(len(rows), 1)

        self.assertAlmostEqual(rows[0]["temperature"], 0.8)
        self.assertAlmostEqual(rows[0]["wind_speed"], 1.54)

        self.assertEqual(
            rows[0]["timestamp"],
            "2026-12-28T10:00:00+00:00"
        )


if __name__ == "__main__":
    unittest.main()