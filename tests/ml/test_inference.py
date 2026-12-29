import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import joblib
import numpy as np
import pandas as pd
from sklearn.dummy import DummyRegressor

from src.ml_layer.features import TIMEZONE, baseline, make_features
from src.ml_layer.inference.predict_price import predict_price
from src.ml_layer.inference.consumer import handle_request


class InferenceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        original = Path.cwd()
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(os.chdir, original)
        os.chdir(self.tmp.name)
        index = pd.date_range('2026-09-01', '2027-03-29', freq='h', tz='UTC')
        self.prices = pd.Series(100.0 + np.arange(len(index)) / 10, index=index)
        features = make_features(self.prices, index[-30:], extra_lags=True)
        self.model = DummyRegressor(strategy='constant', constant=725.4).fit(features, np.zeros(len(features)))
        self.features = list(features.columns)
        self.write_artifact('DK1')
        self.write_artifact('DK2')

    def write_artifact(self, area, method='model'):
        path = Path('models/price/v4') / area / 'model.joblib'
        path.parent.mkdir(parents=True, exist_ok=True)
        joblib.dump({'model': self.model, 'model_version': 'price-v4',
                     'area': area, 'method': method, 'features': self.features,
                     'feature_options': {'extra_lags': True, 'daily_stats': False},
                     'trained_before': '2026-10-01'}, path)

    def test_supplied_history_no_parquet_read(self):
        with patch('src.ml_layer.inference.predict_price.load_prices', side_effect=AssertionError('unexpected disk read')):
            for area in ('DK1', 'DK2'):
                forecast = predict_price('2026-11-25', area, prices=self.prices)
                self.assertEqual(len(forecast), 24)
                self.assertTrue((forecast['PriceArea'] == area).all())
                self.assertTrue(np.allclose(forecast['PredictedPriceDKK'], 725.4))
                self.assertTrue((forecast['ModelVersion'] == 'price-v4').all())
                self.assertTrue(forecast['HourUTC'].is_unique)
                self.assertEqual(str(forecast['HourUTC'].dt.tz), 'UTC')

    def test_request_to_model_to_prediction_events(self):
        start = pd.Timestamp('2026-11-25', tz=TIMEZONE).tz_convert('UTC')
        history = self.prices[(self.prices.index >= start - pd.Timedelta(hours=336)) & (self.prices.index < start)]
        request = {'schema_version': 1, 'request_id': 'synthetic-integration-test',
                   'price_area': 'DK2', 'target_day': '2026-11-25',
                   'issued_at': '2026-11-24T08:00:00Z', 'source': 'historical-replay',
                   'history': [{'hour_utc': timestamp.isoformat(), 'price_dkk': float(value)} for timestamp, value in history.items()]}
        with patch('src.ml_layer.inference.predict_price.load_prices', side_effect=AssertionError('unexpected disk read')):
            events = handle_request(request)
        self.assertEqual(len(events), 24)
        self.assertEqual(len({event['prediction_id'] for event in events}), 24)
        self.assertTrue(all(event['price_area'] == 'DK2' and event['model_version'] == 'price-v4' for event in events))
        np.testing.assert_allclose([event['prediction'] for event in events], 725.4)

    def test_daylight_saving_forecast_lengths(self):
        for day, expected in [('2026-10-25', 25), ('2027-03-28', 23)]:
            with self.subTest(day=day):
                forecast = predict_price(day, 'DK1', prices=self.prices)
                self.assertEqual(len(forecast), expected)
                self.assertTrue((forecast['HourUTC'].dt.tz_convert(TIMEZONE).dt.strftime('%Y-%m-%d') == day).all())

    def test_baseline_artifact_returns_expected_lag_prices(self):
        self.write_artifact('DK1', method='baseline')
        forecast = predict_price('2026-11-25', 'DK1', prices=self.prices)
        start = pd.Timestamp('2026-11-25', tz=TIMEZONE).tz_convert('UTC')
        history = self.prices[self.prices.index < start]
        expected = baseline(make_features(history, forecast['HourUTC'], extra_lags=True))
        np.testing.assert_allclose(forecast['PredictedPriceDKK'], expected.to_numpy())

    def test_rejects_date_inside_training_period(self):
        with self.assertRaises(ValueError):
            predict_price('2026-09-25', 'DK1', prices=self.prices)

    def test_rejects_insufficient_lag_history(self):
        empty = self.prices.iloc[:0]
        with self.assertRaises(ValueError):
            predict_price('2026-11-25', 'DK1', prices=empty)


if __name__ == '__main__':
    unittest.main()
