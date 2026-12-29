import copy
import json
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pandas as pd

from src.ml_layer.inference import consumer


class ConsumerTests(unittest.TestCase):
    def setUp(self):
        self.request = {'schema_version': 1, 'request_id': 'unit-test-DK1-2026-11-25',
                        'price_area': 'DK1', 'target_day': '2026-11-25',
                        'issued_at': '2026-11-24T08:00:00Z', 'source': 'historical-replay',
                        'history': [{'hour_utc': '2026-11-24T06:00:00Z', 'price_dkk': 100.0}]}
        self.forecast = pd.DataFrame({'HourUTC': pd.date_range('2026-11-24T23:00:00Z', periods=24, freq='h'),
                                      'PriceArea': 'DK1', 'PredictedPriceDKK': 725.4, 'ModelVersion': 'price-v4'})

    def test_request_generates_serializable_deterministic_events(self):
        with patch.object(consumer, 'predict_price', return_value=self.forecast) as predict:
            events = consumer.handle_request(self.request)
            repeated = consumer.handle_request(self.request)
        self.assertEqual(events, repeated)
        self.assertEqual(len(events), 24)
        self.assertEqual(len({event['prediction_id'] for event in events}), 24)
        self.assertEqual(events[0]['price_area'], 'DK1')
        self.assertEqual(events[0]['target'], 'electricity_price')
        self.assertEqual(events[0]['prediction'], 725.4)
        self.assertEqual(events[0]['unit'], 'DKK/MWh')
        self.assertEqual(events[0]['model_version'], 'price-v4')
        self.assertEqual(events[0]['issued_at'], self.request['issued_at'])
        self.assertEqual(events[0]['source'], 'historical-replay')
        json.dumps(events, allow_nan=False)
        self.assertEqual(predict.call_args.args, ('2026-11-25', 'DK1'))
        supplied = predict.call_args.kwargs['prices']
        self.assertEqual(float(supplied.iloc[0]), 100.0)
        self.assertEqual(str(supplied.index.tz), 'UTC')

    def test_rejects_unsupported_schema_and_zone(self):
        for change in ({'schema_version': 2}, {'price_area': 'XX'}):
            with self.subTest(change=change):
                request = {**self.request, **change}
                with patch.object(consumer, 'predict_price') as predict:
                    with self.assertRaises(ValueError):
                        consumer.handle_request(request)
                    predict.assert_not_called()

    def test_rejects_duplicate_history(self):
        request = copy.deepcopy(self.request)
        request['history'] *= 2
        with patch.object(consumer, 'predict_price') as predict:
            with self.assertRaises(ValueError):
                consumer.handle_request(request)
            predict.assert_not_called()

    def test_commit_follows_all_producer_acknowledgements(self):
        broker_consumer, broker_producer = Mock(), Mock()
        message = SimpleNamespace(value=json.dumps(self.request).encode('utf-8'))
        broker_consumer.poll.side_effect = [{'partition': [message]}, KeyboardInterrupt()]
        order = []
        broker_producer.send.side_effect = [Mock(get=Mock(side_effect=lambda **_: order.append('ack1'))),
                                            Mock(get=Mock(side_effect=lambda **_: order.append('ack2')))]
        broker_consumer.commit.side_effect = lambda: order.append('commit')
        with patch.object(consumer, 'KafkaConsumer', return_value=broker_consumer), \
             patch.object(consumer, 'KafkaProducer', return_value=broker_producer), \
             patch.object(consumer, 'handle_request', return_value=[{'prediction_id': 'a'}, {'prediction_id': 'b'}]):
            consumer.main()
        self.assertEqual(order, ['ack1', 'ack2', 'commit'])
        broker_consumer.close.assert_called_once()
        broker_producer.close.assert_called_once()

    def test_failed_publication_does_not_commit_input(self):
        broker_consumer, broker_producer = Mock(), Mock()
        message = SimpleNamespace(value=json.dumps(self.request).encode('utf-8'))
        broker_consumer.poll.return_value = {'partition': [message]}
        broker_producer.send.return_value.get.side_effect = RuntimeError('broker unavailable')
        with patch.object(consumer, 'KafkaConsumer', return_value=broker_consumer), \
             patch.object(consumer, 'KafkaProducer', return_value=broker_producer), \
             patch.object(consumer, 'handle_request', return_value=[{'prediction_id': 'a'}]):
            with self.assertRaises(RuntimeError):
                consumer.main()
        broker_consumer.commit.assert_not_called()
        broker_consumer.close.assert_called_once()
        broker_producer.close.assert_called_once()


if __name__ == '__main__':
    unittest.main()
