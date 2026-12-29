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


def main():
    prices = load_prices("DK1")

    # Use identical evaluation samples for every experiment
    basic = make_features(prices, prices.index)
    y = prices.reindex(basic.index)
    naive = baseline(basic)

    days = basic.index.tz_convert(TIMEZONE).normalize()
    valid = y.notna() & naive.notna()

    # Define feature configurations
    configurations = {
        "V3 - Basic": {},
        "V4A - Extra lags": {
            "extra_lags": True,
        },
        "V4B - Daily statistics": {
            "daily_stats": True,
        },
        "V4C - Both": {
            "extra_lags": True,
            "daily_stats": True,
        },
    }

    months = [
        "2026-08-01",
        "2026-09-01",
        "2026-10-01",
    ]

    results = []

    for name, options in configurations.items():
        X = make_features(
            prices,
            prices.index,
            **options,
        )

        for month in months:
            start = pd.Timestamp(month, tz=TIMEZONE)
            end = start + pd.DateOffset(months=1)

            train = (days < start) & valid
            val = (days >= start) & (days < end) & valid

            model = make_pipeline(
                SimpleImputer(strategy="median"),
                StandardScaler(),
                Ridge(alpha=10.0),
            )

            model.fit(X.loc[train], y.loc[train])

            predictions = model.predict(X.loc[val])

            results.append({
                "Month": start.strftime("%Y-%m"),
                "Features": name,
                "MAE": mean_absolute_error(
                    y.loc[val], predictions
                ),
                "RMSE": root_mean_squared_error(
                    y.loc[val], predictions
                ),
            })

    results_df = pd.DataFrame(results)

    print("\nIndividual validation results:")
    print(results_df.round(2).to_string(index=False))

    summary = (
        results_df.groupby("Features")[["MAE", "RMSE"]]
        .mean()
        .sort_values("MAE")
    )

    print("\nAverage performance:")
    print(summary.round(2).to_string())


if __name__ == "__main__":
    main()
