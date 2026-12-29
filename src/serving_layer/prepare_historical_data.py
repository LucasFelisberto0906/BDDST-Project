import csv
import json
from pathlib import Path

RAW_DIR = Path("data/raw/historical")
OUTPUT_DIR = Path("data/processed/serving")

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

PRICE_FIELDS = [
    "PriceArea",
    "TimeUTC",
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


def export_dataset(dataset, fields, output_name):
    output_path = OUTPUT_DIR / output_name
    count = 0

    with output_path.open(
        "w", newline="", encoding="utf-8"
    ) as output:
        writer = csv.writer(output)

        for area in ["DK1", "DK2"]:
            input_path = RAW_DIR / f"{dataset}_{area}.json"

            with input_path.open(encoding="utf-8") as source:
                records = json.load(source)["records"]

            for record in records:
                writer.writerow([record[field] for field in fields])
                count += 1

    print(f"{output_path}: {count} records exported")


if __name__ == "__main__":
    export_dataset(
        "DayAheadPrices",
        PRICE_FIELDS,
        "energinet_prices.csv",
    )

    export_dataset(
        "ProductionConsumptionSettlement",
        PRODUCTION_FIELDS,
        "energinet_production.csv",
    )