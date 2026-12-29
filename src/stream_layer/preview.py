"""Inspect a sample from each live source without writing files or using Kafka."""

from src.input_layer.dmi import client as dmi
from src.input_layer.energinet import client as energy
from src.common.http_client import get_json

def main():
    dataset = energy.CONFIG["realtime"]
    records = get_json(f"{energy.BASE_URL}/{dataset}", {"limit": 1})["records"]
    for row in records:
        print(
            "Energinet",
            row["PriceArea"],
            row["Minutes5UTC"],
            "UTC",
            row["OnshoreWindPower"],
            "MW onshore wind",
            flush=True,
        )
    station = next(iter(dmi.CONFIG["stations"].values()))
    parameter = dmi.CONFIG["parameters"][0]
    features = list(
        dmi.iter_features(
            "observation",
            {
                "stationId": station,
                "parameterId": parameter,
            },
            limit=1,
        )
    )
    for feature in features:
        row = feature["properties"]
        print(
            "DMI", row["stationId"], row["observed"], row["parameterId"], row["value"]
        )
    if not records or not features:
        raise SystemExit("At least one source returned no records")


if __name__ == "__main__":
    main()