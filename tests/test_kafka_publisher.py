import unittest
from unittest.mock import MagicMock, patch

from src.stream_layer.producers.kafka_publisher import (
    KafkaPublisher,
    CONFIG,
)


class KafkaPublisherTests(unittest.TestCase):

    def setUp(self):
        self.producer = MagicMock()

        self.publisher = KafkaPublisher(
            producer=self.producer
        )

        self.topic = "electricity.production.raw"

        self.event = {
            "event_id": "event-001",
            "record_key": "energinet-DK1-2026-12-28T12:00",
            "payload": {
                "OnshoreWindPower": 1500.0
            }
        }

    def test_successful_publication(self):
        result = self.publisher.publish(
            self.topic, self.event
        )

        self.assertTrue(result)

        self.producer.send.assert_called_once_with(
            self.topic,
            key=self.event["record_key"],
            value=self.event
        )

        self.producer.send.return_value.get.assert_called_once()

    def test_duplicate_event(self):
        first = self.publisher.publish(
            self.topic, self.event
        )

        second = self.publisher.publish(
            self.topic, self.event
        )

        self.assertTrue(first)
        self.assertFalse(second)

        self.assertEqual(
            self.producer.send.call_count, 1
        )

    def test_revised_event(self):
        updated_event = {
            **self.event,
            "event_id": "event-002",
            "payload": {
                "OnshoreWindPower": 1600.0
            }
        }

        self.publisher.publish(
            self.topic, self.event
        )

        result = self.publisher.publish(
            self.topic, updated_event
        )

        self.assertTrue(result)

        self.assertEqual(
            self.producer.send.call_count, 2
        )

    def test_failed_publication(self):
        self.producer.send.return_value.get.side_effect = [
            TimeoutError("Kafka acknowledgement timeout"),
            None
        ]

        with self.assertRaises(TimeoutError):
            self.publisher.publish(
                self.topic, self.event
            )

        result = self.publisher.publish(
            self.topic, self.event
        )

        self.assertTrue(result)

        self.assertEqual(
            self.producer.send.call_count, 2
        )

    def test_bounded_cache(self):
        with patch.dict(
            CONFIG["producer"],
            {"max_cached_events": 2}
        ):
            publisher = KafkaPublisher(
                producer=self.producer
            )

            for i in range(3):
                publisher.publish(
                    self.topic,
                    {
                        **self.event,
                        "event_id": f"event-{i}"
                    }
                )

            self.assertEqual(len(publisher.seen), 2)
            self.assertNotIn("event-0", publisher.seen)
            self.assertIn("event-2", publisher.seen)


if __name__ == "__main__":
    unittest.main()