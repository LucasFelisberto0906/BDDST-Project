import argparse
from pathlib import Path

import numpy as np
import pandas as pd

PRICE_FIELDS = [
    "PriceArea",    "TimeUTC",
    "DayAheadPriceEUR",
    "DayAheadPriceDKK",
]

PRODUCTION_FIELDS = [
    "PriceArea",
    "HourUTC",
    "CentralPowerMWh",
    "LocalPowerMWh",
    "CommercialPowerMWh",
    "LocalPowerSelfConMWh",
    "OffshoreWindLt100MW_MWh",
    "OffshoreWindGe100MW_MWh",
    "OnshoreWindLt50kW_MWh",
    "OnshoreWindGe50kW_MWh",
    "HydroPowerMWh",
    "SolarPowerLt10kW_MWh",
    "SolarPowerGe10Lt40kW_MWh",
    "SolarPowerGe40kW_MWh",
    "SolarPowerSelfConMWh",
    "GrossConsumptionMWh",
    "PowerToHeatMWh",
]

ENERGY_WEATHER_FIELDS = [
    "PriceArea", "HourUTC", "AvgPriceDKK", "AvgPriceEUR",
    "GrossConsumptionMWh", "WindProductionMWh", "SolarProductionMWh",
    "TemperatureC", "WindSpeedMS",
]

OPTIONAL_PRODUCTION_FIELDS = {
    "CentralPowerMWh",
    "LocalPowerMWh",
    "CommercialPowerMWh",
    "LocalPowerSelfConMWh",
    "HydroPowerMWh",
    "PowerToHeatMWh",
}


def export_dataset(input_dir, output_dir, dataset, fields, output_name,
                   optional=()):
    # Read Spark output, including PriceArea from the Parquet partition.
    frame = pd.read_parquet(input_dir / dataset, columns=fields)
    if set(frame["PriceArea"].dropna().unique()) != {"DK1", "DK2"}:
        raise ValueError(f"{dataset}: missing or unexpected price areas")
    if frame[fields[:2]].isna().any().any():
        raise ValueError(f"{dataset}: missing primary keys")

    time_col = fields[1]
    frame[time_col] = pd.to_datetime(frame[time_col], utc=True, errors="raise")
    if frame.duplicated(fields[:2]).any():
        raise ValueError(f"{dataset}: duplicate primary keys")
    if (frame[time_col] != frame[time_col].dt.floor("min")).any():
        raise ValueError(f"{dataset}: unexpected timestamp precision")
    if dataset == "prices":
        if not frame[time_col].dt.minute.isin([0, 15, 30, 45]).all():
            raise ValueError(f"{dataset}: invalid 15-minute timestamp")
    elif (frame[time_col].dt.minute != 0).any():
        raise ValueError(f"{dataset}: invalid hourly timestamp")

    for field in fields[2:]:
        values = pd.to_numeric(frame[field], errors="raise")
        if (field not in optional and values.isna().any()) or np.isinf(
            values.dropna().to_numpy(dtype=float)
        ).any():
            raise ValueError(f"{dataset}: invalid numeric data in {field}")
        frame[field] = values

    frame[time_col] = frame[time_col].dt.strftime("%Y-%m-%dT%H:%M:%S")
    output_path = output_dir / output_name
    frame.sort_values(fields[:2]).to_csv(
        output_path, columns=fields, header=False, index=False, na_rep=""
    )
    print(f"{output_path}: {len(frame)} records exported")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-dir", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path,
                        default=Path("data/processed/serving"))
    args = parser.parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True)

    export_dataset(args.input_dir, args.output_dir, "prices", PRICE_FIELDS,
                   "energinet_prices.csv")
    export_dataset(args.input_dir, args.output_dir, "production",
                   PRODUCTION_FIELDS, "energinet_production.csv",
                   OPTIONAL_PRODUCTION_FIELDS)
    export_dataset(args.input_dir, args.output_dir, "historical",
                   ENERGY_WEATHER_FIELDS, "energy_weather.csv")