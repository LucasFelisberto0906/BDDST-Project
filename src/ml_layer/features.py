import numpy as np
import pandas as pd

TIMEZONE = "Europe/Copenhagen"


def load_prices(area="DK1"):
    df = pd.read_parquet("data/processed/historical")

    df = df[df["PriceArea"] == area].copy()
    df["HourUTC"] = pd.to_datetime(df["HourUTC"], utc=True)

    prices = (
        df.set_index("HourUTC")["AvgPriceDKK"]
        .sort_index()
    )

    if prices.empty or not prices.index.is_unique:
        raise ValueError("Missing or duplicate price data")

    return prices


def make_features(
    prices,
    targets,
    extra_lags=False,
    daily_stats=False,
):
    targets = pd.DatetimeIndex(targets).tz_convert("UTC")
    local = targets.tz_convert(TIMEZONE)

    X = pd.DataFrame(index=targets)

    # Historical price lags
    lags = [24, 48, 168]

    if extra_lags:
        lags += [72, 96, 336]

    for hours in lags:
        lag_time = targets - pd.Timedelta(hours=hours)
        values = prices.reindex(lag_time).to_numpy()

        allowed = (
            lag_time.tz_convert(TIMEZONE).normalize()
            < local.normalize()
        )

        X[f"price_{hours}h"] = np.where(
            allowed, values, np.nan
        )

    # Calendar features
    X["hour_sin"] = np.sin(2 * np.pi * local.hour / 24)
    X["hour_cos"] = np.cos(2 * np.pi * local.hour / 24)
    X["day_of_week"] = local.dayofweek
    X["weekend"] = (local.day_of_week >= 5).astype(int)

    # Historical daily price statistics
    if daily_stats:
        delivery_days = (
            prices.index.tz_convert(TIMEZONE).normalize()
        )

        daily = (
            prices.groupby(delivery_days)
            .agg(["mean", "min", "max", "std"])
            .asfreq("D")
        )

        previous_day = (
            local.normalize() - pd.DateOffset(days=1)
        )

        for stat in ["mean", "min", "max", "std"]:
            X[f"previous_day_{stat}"] = (
                daily[stat]
                .reindex(previous_day)
                .to_numpy()
            )

        weekly_mean = (
            daily["mean"]
            .rolling(7, min_periods=3)
            .mean()
        )

        X["previous_7day_mean"] = (
            weekly_mean
            .reindex(previous_day)
            .to_numpy()
        )

    return X


def baseline(X):
    return (
        X["price_24h"]
        .fillna(X["price_48h"])
        .fillna(X["price_168h"])
    )
