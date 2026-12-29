import pandas as pd

from sklearn.base import clone
from sklearn.ensemble import HistGradientBoostingRegressor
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
    X = make_features(prices, prices.index)
    y = prices.reindex(X.index)
    naive = baseline(X)

    days = X.index.tz_convert(TIMEZONE).normalize()
    valid = y.notna() & naive.notna()

    gradient_boosting = HistGradientBoostingRegressor(
        max_iter=100,
        max_leaf_nodes=15,
        min_samples_leaf=20,
        random_state=42,
    )

    ridge = make_pipeline(
        SimpleImputer(strategy="median"),
        StandardScaler(),
        Ridge(alpha=10.0),
    )

    models = {
        "V1 - Gradient Boosting": (gradient_boosting, False),
        "V2 - Residual": (gradient_boosting, True),
        "V3 - Ridge": (ridge, False),
    }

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

        actual = y.loc[val]

        print(f"\nValidation month: {start:%Y-%m}")
        print("Training samples:", train.sum())
        print("Validation samples:", val.sum())

        results.append({
            "Month": start.strftime("%Y-%m"),
            "Model": "Baseline",
            "MAE": mean_absolute_error(actual, naive.loc[val]),
            "RMSE": root_mean_squared_error(
                actual, naive.loc[val]
            ),
        })

        for name, (estimator, is_residual) in models.items():
            model = clone(estimator)

            target = y - naive if is_residual else y

            model.fit(X.loc[train], target.loc[train])

            predictions = model.predict(X.loc[val])

            if is_residual:
                predictions = predictions + naive.loc[val].to_numpy()

            results.append({
                "Month": start.strftime("%Y-%m"),
                "Model": name,
                "MAE": mean_absolute_error(actual, predictions),
                "RMSE": root_mean_squared_error(actual, predictions),
            })

    results_df = pd.DataFrame(results)

    print("\nIndividual validation results:")
    print(results_df.round(2).to_string(index=False))

    summary = (
        results_df.groupby("Model")[["MAE", "RMSE"]]
        .mean()
        .sort_values("MAE")
    )

    print("\nAverage performance across validation periods:")
    print(summary.round(2).to_string())


if __name__ == "__main__":
    main()
