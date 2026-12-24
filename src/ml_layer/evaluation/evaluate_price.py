import argparse

import matplotlib.pyplot as plt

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

from src.ml_layer.inference.predict_price import predict_price


def evaluate_price(target_day, area):
    forecast = predict_price(target_day, area)
    forecast = forecast.set_index("HourUTC")

    prices = load_prices(area)

    forecast["ActualPriceDKK"] = prices.reindex(
        forecast.index
    )

    X = make_features(prices, forecast.index)
    forecast["BaselinePriceDKK"] = baseline(X)

    forecast = forecast.dropna(subset=[
        "ActualPriceDKK",
        "PredictedPriceDKK",
        "BaselinePriceDKK",
    ])

    if forecast.empty:
        raise ValueError("No matching actual prices")

    actual = forecast["ActualPriceDKK"]
    predicted = forecast["PredictedPriceDKK"]
    naive = forecast["BaselinePriceDKK"]

    print(f"\nEvaluation for {area} - {target_day}")
    print("Model MAE:", mean_absolute_error(actual, predicted))
    print("Model RMSE:", root_mean_squared_error(actual, predicted))
    print("Baseline MAE:", mean_absolute_error(actual, naive))
    print("Baseline RMSE:", root_mean_squared_error(actual, naive))

    forecast.index = forecast.index.tz_convert(TIMEZONE)

    plt.figure(figsize=(14, 6))

    plt.plot(forecast.index, actual, label="Actual")
    plt.plot(forecast.index, predicted, label="ML prediction")
    plt.plot(
        forecast.index,
        naive,
        label="Baseline",
        linestyle="--",
    )

    plt.title(f"{area} Electricity Price Forecast - {target_day}")
    plt.xlabel("Time")
    plt.ylabel("Electricity price (DKK/MWh)")
    plt.legend()
    plt.grid(alpha=0.3)
    plt.tight_layout()
    plt.show()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument("target_day")

    parser.add_argument(
        "--area",
        choices=["DK1", "DK2"],
        default="DK1",
    )

    args = parser.parse_args()

    evaluate_price(args.target_day, args.area)
