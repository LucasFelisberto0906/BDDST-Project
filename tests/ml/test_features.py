import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd

from src.ml_layer.features import TIMEZONE, baseline, load_prices, make_features


class FeatureTests(unittest.TestCase):
    def setUp(self):
        self.index = pd.date_range('2026-09-01', '2026-11-30', freq='h', tz='UTC')
        self.prices = pd.Series(np.arange(len(self.index), dtype=float), index=self.index)

    def test_base_and_v4_feature_columns(self):
        target = pd.DatetimeIndex(['2026-11-25T10:00:00Z'])
        basic = make_features(self.prices, target)
        extended = make_features(self.prices, target, extra_lags=True)
        self.assertEqual(list(basic.columns), [
            'price_24h', 'price_48h', 'price_168h', 'hour_sin',
            'hour_cos', 'day_of_week', 'weekend',
        ])
        self.assertTrue({'price_72h', 'price_96h', 'price_336h'}.issubset(extended.columns))
        self.assertEqual(len(extended.columns), 10)
        for lag in (24, 48, 72, 96, 168, 336):
            self.assertEqual(extended.iloc[0][f'price_{lag}h'], self.prices.loc[target[0] - pd.Timedelta(hours=lag)])

    def test_missing_hour_is_not_replaced_by_neighbor(self):
        target = pd.DatetimeIndex(['2026-11-25T10:00:00Z'])
        missing = target[0] - pd.Timedelta(hours=24)
        prices = self.prices.drop(missing)
        X = make_features(prices, target)
        self.assertTrue(pd.isna(X.iloc[0]['price_24h']))
        self.assertEqual(baseline(X).iloc[0], prices.loc[target[0] - pd.Timedelta(hours=48)])

    def test_baseline_fallback_order(self):
        X = pd.DataFrame({'price_24h': [1.0, np.nan, np.nan, np.nan],
                          'price_48h': [2.0, 3.0, np.nan, np.nan],
                          'price_168h': [4.0, 5.0, 6.0, np.nan]})
        self.assertEqual(baseline(X).iloc[:3].tolist(), [1.0, 3.0, 6.0])
        self.assertTrue(pd.isna(baseline(X).iloc[3]))

    def test_fall_back_day_does_not_use_same_delivery_day_price(self):
        start = pd.Timestamp('2026-10-25', tz=TIMEZONE)
        end = start + pd.DateOffset(days=1)
        targets = pd.date_range(start, end, freq='h', inclusive='left').tz_convert('UTC')
        self.assertEqual(len(targets), 25)
        offline = make_features(self.prices, targets, extra_lags=True)
        history = self.prices[self.prices.index < start.tz_convert('UTC')]
        online = make_features(history, targets, extra_lags=True)
        pd.testing.assert_frame_equal(offline, online)
        # 24 hours before the final hour of a 25-hour delivery day is in that same day.
        self.assertTrue(pd.isna(offline.iloc[-1]['price_24h']))

    def test_load_prices_rejects_duplicate_timestamps(self):
        df = pd.DataFrame({'PriceArea': ['DK1', 'DK1'], 'HourUTC': ['2026-10-01', '2026-10-01'], 'AvgPriceDKK': [1, 2]})
        with patch('src.ml_layer.features.pd.read_parquet', return_value=df):
            with self.assertRaises(ValueError):
                load_prices('DK1')


if __name__ == '__main__':
    unittest.main()
