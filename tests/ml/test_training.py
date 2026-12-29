import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import joblib
import numpy as np
import pandas as pd

from src.ml_layer.features import TIMEZONE, baseline, make_features
from src.ml_layer.training import train_price


class TrainingTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        original = Path.cwd()
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(os.chdir, original)
        os.chdir(self.tmp.name)
        index = pd.date_range('2026-06-01', '2026-11-30 23:00', freq='h', tz='UTC')
        t = np.arange(len(index))
        self.prices = pd.Series(500 + 50 * np.sin(t * 2 * np.pi / 24) + 10 * np.cos(t * 2 * np.pi / 168), index=index)

    def train(self, area, prices):
        with patch.object(train_price, 'load_prices', return_value=prices) as load:
            train_price.main(area)
            load.assert_called_once_with(area)
        path = Path('models/price/v4') / area
        artifact = joblib.load(path / 'model.joblib')
        metadata = json.loads((path / 'metadata.json').read_text(encoding='utf-8'))
        return artifact, metadata

    def test_training_saves_both_area_artifacts_with_expected_metadata(self):
        for area in ('DK1', 'DK2'):
            artifact, metadata = self.train(area, self.prices)
            self.assertEqual(metadata['area'], area)
            self.assertEqual(metadata['model_version'], 'price-v4')
            self.assertEqual(metadata['feature_options'], {'extra_lags': True, 'daily_stats': False})
            self.assertEqual(metadata['trained_before'], '2026-11-01')
            X = make_features(self.prices, self.prices.index, extra_lags=True)
            expected_rows = ((X.index.tz_convert(TIMEZONE).normalize() < pd.Timestamp('2026-11-01', tz=TIMEZONE)) & baseline(X).notna()).sum()
            self.assertEqual(metadata['training_samples'], int(expected_rows))
            self.assertIn(metadata['method'], ('model', 'baseline'))
            self.assertEqual(artifact['features'], list(X.columns))
            self.assertEqual(artifact['metrics'], metadata['metrics'])
            self.assertTrue(all(np.isfinite(v) for v in metadata['metrics'].values()))
            self.assertTrue(np.all(np.isfinite(artifact['model'].predict(X.iloc[-24:]))))

    def test_november_does_not_affect_training_or_validation(self):
        original, original_metadata = self.train('DK1', self.prices)
        modified = self.prices.copy()
        cutoff = pd.Timestamp('2026-11-01', tz=TIMEZONE).tz_convert('UTC')
        modified.loc[modified.index >= cutoff] += 100_000
        changed, changed_metadata = self.train('DK1', modified)
        self.assertEqual(original_metadata['training_samples'], changed_metadata['training_samples'])
        for name, value in original_metadata['metrics'].items():
            self.assertAlmostEqual(value, changed_metadata['metrics'][name])
        np.testing.assert_allclose(original['model'].named_steps['ridge'].coef_, changed['model'].named_steps['ridge'].coef_)
        self.assertAlmostEqual(original['model'].named_steps['ridge'].intercept_, changed['model'].named_steps['ridge'].intercept_)


if __name__ == '__main__':
    unittest.main()
