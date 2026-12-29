import argparse
import json

from pathlib import Path
from datetime import datetime, timezone

import joblib
import pandas as pd

from sklearn.linear_model import Ridge
from sklearn.pipeline import make_pipeline
from sklearn.impute import SimpleImputer
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import (
    mean_absolute_error,
    root_mean_squared_error,
)

from src.ml_layer.features import (
    load_prices,
    make_features,
    baseline,
    TIMEZONE,
)


MODEL_VERSION = "price-v4"

FEATURE_OPTIONS = {
    "extra_lags": True,
    "daily_stats": False,
}


def create_model():
    return make_pipeline(
        SimpleImputer(strategy="median"),
        StandardScaler(),
        Ridge(alpha=10.0),
    )


def main(area):
    prices = load_prices(area)

    X = make_features(
        prices,
        prices.index,
        **FEATURE_OPTIONS,
    )

    y = prices.reindex(X.index)
    naive = baseline(X)

    days = X.index.tz_convert(TIMEZONE).normalize()
    valid = y.notna() & naive.notna()

    months = [
        "2026-08-01",
        "2026-09-01",
        "2026-10-01",
    ]

    results = []

    for month in months:
        start = pd.Timestamp(month, tz=TIMEZONE)
        end = start + pd.DateOffset(months=1)

        train = (days < start) & valid
        val = (days >= start) & (days < end) & valid

        model = create_model()

        model.fit(X.loc[train], y.loc[train])

        predictions = model.predict(X.loc[val])

        results.append({
            "month": start.strftime("%Y-%m"),
            "baseline_mae": mean_absolute_error(
                y.loc[val], naive.loc[val]
            ),
            "model_mae": mean_absolute_error(
                y.loc[val], predictions
            ),
            "baseline_rmse": root_mean_squared_error(
                y.loc[val], naive.loc[val]
            ),
            "model_rmse": root_mean_squared_error(
                y.loc[val], predictions
            ),
        })

    results_df = pd.DataFrame(results)

    print(f"\nValidation results for {area}:")
    print(results_df.round(2).to_string(index=False))

    metrics = {
        column: float(results_df[column].mean())
        for column in [
            "baseline_mae",
            "model_mae",
            "baseline_rmse",
            "model_rmse",
        ]
    }

    print("\nAverage validation metrics:")
    print(metrics)

    selected = (
        "model"
        if metrics["model_mae"] < metrics["baseline_mae"]
        else "baseline"
    )

    print("Selected method:", selected)

    trained_before = "2026-11-01"

    cutoff = pd.Timestamp(
        trained_before,
        tz=TIMEZONE,
    )

    final_train = (days < cutoff) & valid

    final_model = create_model()
    final_model.fit(X.loc[final_train], y.loc[final_train])

    print("Final training samples:", final_train.sum())

    metadata = {
        "model_version": MODEL_VERSION,
        "area": area,
        "method": selected,
        "algorithm": "Ridge Regression",
        "features": list(X.columns),
        "feature_options": FEATURE_OPTIONS,
        "metrics": metrics,
        "trained_before": trained_before,
        "training_samples": int(final_train.sum()),
        "trained_at": datetime.now(timezone.utc).isoformat(),
    }

    model_dir = Path("models/price/v4") / area
    model_dir.mkdir(parents=True, exist_ok=True)

    joblib.dump(
        {
            **metadata,
            "model": final_model,
        },
        model_dir / "model.joblib",
    )

    with open(
        model_dir / "metadata.json",
        "w",
        encoding="utf-8",
    ) as file:
        json.dump(metadata, file, indent=4)

    print("\nModel saved to:", model_dir)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--area",
        choices=["DK1", "DK2"],
        default="DK1",
    )

    args = parser.parse_args()
    main(args.area)
