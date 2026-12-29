import os
import json

import pandas as pd

from kafka import KafkaConsumer, KafkaProducer

from src.ml_layer.inference.predict_price import predict_price


BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092",
)

INPUT_TOPIC = os.getenv(
    "ML_INPUT_TOPIC",
    "ml-features",
)

OUTPUT_TOPIC = os.getenv(
    "ML_OUTPUT_TOPIC",
    "ml-predictions",
)


def handle_request(request):
    if request["schema_version"] != 1:
        raise ValueError("Unsupported schema version")

    area = request["price_area"]
    target_day = request["target_day"]
    request_id = request["request_id"]

    if area not in ["DK1", "DK2"]:
        raise ValueError("Unsupported price area")

    # Convert incoming history into a Pandas time series
    history = pd.DataFrame(request["history"])

    history["hour_utc"] = pd.to_datetime(
        history["hour_utc"],
        utc=True,
    )

    history["price_dkk"] = pd.to_numeric(
        history["price_dkk"],
        errors="raise",
    )

    prices = (
        history.set_index("hour_utc")["price_dkk"]
        .sort_index()
    )

    if prices.empty or not prices.index.is_unique:
        raise ValueError("Missing or duplicate price history")

    # Generate predictions using the Kafka input
    forecast = predict_price(
        target_day,
        area,
        prices=prices,
    )

    events = []

    for row in forecast.itertuples(index=False):
        target_hour = row.HourUTC.isoformat()

        prediction_id = (
            f"{request_id}:{target_hour}:{row.ModelVersion}"
        )

        events.append({
            "schema_version": 1,
            "prediction_id": prediction_id,
            "request_id": request_id,
            "price_area": area,
            "issued_at": request["issued_at"],
            "target_hour": target_hour,
            "target": "electricity_price",
            "prediction": float(row.PredictedPriceDKK),
            "unit": "DKK/MWh",
            "model_version": row.ModelVersion,
            "source": request["source"],
        })

    return events


def main():
    consumer = KafkaConsumer(
        INPUT_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id="ml-price-inference-v1",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        max_poll_records=1,
    )

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        acks="all",
        value_serializer=lambda value: json.dumps(
            value,
            allow_nan=False,
        ).encode("utf-8"),
    )

    print(f"Listening for requests on {INPUT_TOPIC}")

    try:
        while True:
            batches = consumer.poll(
                timeout_ms=1000,
                max_records=1,
            )

            for messages in batches.values():
                for message in messages:
                    request = json.loads(
                        message.value.decode("utf-8")
                    )

                    events = handle_request(request)

                    futures = [
                        producer.send(
                            OUTPUT_TOPIC,
                            key=event["prediction_id"].encode("utf-8"),
                            value=event,
                        )
                        for event in events
                    ]

                    # Wait until Kafka acknowledges all predictions
                    for future in futures:
                        future.get(timeout=30)

                    # Commit only after successful publication
                    consumer.commit()

                    print(
                        f"Published {len(events)} predictions "
                        f"for {request['price_area']} "
                        f"on {request['target_day']}"
                    )

    except KeyboardInterrupt:
        print("\nStopping inference service")

    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()
