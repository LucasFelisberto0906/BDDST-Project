import argparse
from pathlib import Path

import joblib
import pandas as pd

from src.ml_layer.features import (
    load_prices,
    make_features,
    baseline,
    TIMEZONE,
)


def predict_price(target_day, area="DK1", prices=None):
    model_path = (
        Path("models/price/v4")
        / area
        / "model.joblib"
    )

    artifact = joblib.load(model_path)

    start = pd.Timestamp(target_day, tz=TIMEZONE)
    end = start + pd.DateOffset(days=1)

    cutoff = pd.Timestamp(
        artifact["trained_before"],
        tz=TIMEZONE,
    )

    if start < cutoff:
        raise ValueError(
            "Forecast date overlaps model training period"
        )

    targets = pd.date_range(
        start,
        end,
        freq="h",
        inclusive="left",
    ).tz_convert("UTC")

    if prices is None:
        prices = load_prices(area)

    history = prices[
        prices.index < start.tz_convert("UTC")
    ]

    X = make_features(
        history,
        targets,
        **artifact["feature_options"],
    )

    X = X[artifact["features"]]

    if baseline(X).isna().any():
        raise ValueError("Insufficient historical price data")

    if artifact["method"] == "model":
        predictions = artifact["model"].predict(X)
    else:
        predictions = baseline(X).to_numpy()

    return pd.DataFrame({
        "HourUTC": targets,
        "PriceArea": area,
        "PredictedPriceDKK": predictions,
        "ModelVersion": artifact["model_version"],
    })


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument("target_day")

    parser.add_argument(
        "--area",
        choices=["DK1", "DK2"],
        default="DK1",
    )

    args = parser.parse_args()

    forecast = predict_price(
        args.target_day,
        args.area,
    )

    print(forecast.to_string(index=False))
