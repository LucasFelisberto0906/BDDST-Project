from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect, Query
from kafka import KafkaConsumer
from kafka.errors import KafkaError
import phoenixdb
import json
import asyncio
from datetime import datetime, timezone
from threading import Thread, Lock, Event
import os

app = FastAPI(title="Big Data REST Service")


# --------------------------------
# GLOBAL VARIABLES
# --------------------------------

latest_weather = {
    "DK1": None,
    "DK2": None
}

latest_predictions = {
    "DK1": None,
    "DK2": None
}

weather_lock = Lock()
prediction_lock = Lock()

stop_event = Event()

consumer_thread = None
prediction_consumer_thread = None


# --------------------------------
# PHOENIX CONNECTION
# --------------------------------

# PHOENIX_URL = "http://phoenix-queryserver:8765/"
PHOENIX_URL = os.getenv(
    "PHOENIX_URL",
    "http://localhost:8765/"
)

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"
)

WEATHER_TOPIC = os.getenv(
    "WEATHER_TOPIC",
    "weather"
)

ML_OUTPUT_TOPIC = os.getenv(
    "ML_OUTPUT_TOPIC",
    "ml-predictions"
)

def get_phoenix_connection():

    return phoenixdb.connect(
        PHOENIX_URL,
        autocommit=True
    )


# --------------------------------
# WEATHER KAFKA CONSUMER
# --------------------------------
def parse_timestamp(value):

    timestamp = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(
            tzinfo=timezone.utc
        )

    return timestamp.astimezone(timezone.utc)


def consume_kafka():

    global latest_weather

    consumer = None

    try:

        consumer = KafkaConsumer(
            WEATHER_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id='weather-group'
        )

        print(f"Kafka consumer started. Listening to topic: {WEATHER_TOPIC}")

        while not stop_event.is_set():

            messages = consumer.poll(timeout_ms=1000)

            for records in messages.values():

                for message in records:

                    if message.value is None:
                        continue

                    try:

                        decoded = message.value.decode('utf-8').strip()

                        if not decoded:
                            continue

                        try:
                            weather_data = json.loads(decoded)

                            area = weather_data["price_area"]

                            if area not in latest_weather:
                                continue

                        except json.JSONDecodeError:
                            print(f"Non-JSON Kafka message: {decoded}")
                            continue

                        # Get the timestamp of the incoming observation
                        incoming_timestamp = parse_timestamp(
                            weather_data["timestamp"]
                        )


                        with weather_lock:
                            current = latest_weather[area]

                            # Only update if the observation is newer
                            if (
                                current is None
                                or incoming_timestamp >= parse_timestamp(
                                    current["timestamp"]
                                )
                            ):
                                latest_weather[area] = weather_data

                                print(f"Received Kafka message: {weather_data}")

                    except Exception as e:
                        print(f"Error processing weather message: {e}")

    except KafkaError as e:
        print(f"Kafka error: {e}")

    except Exception as e:
        print(f"Kafka consumer error: {e}")

    finally:

        if consumer is not None:
            consumer.close()

        print("Weather Kafka consumer stopped.")


# --------------------------------
# PREDICTION KAFKA CONSUMER
# --------------------------------

def consume_predictions():

    consumer = None

    try:

        consumer = KafkaConsumer(
            ML_OUTPUT_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id='predictions-group'
        )

        print(f"Kafka consumer started. Listening to topic: {ML_OUTPUT_TOPIC}")

        while not stop_event.is_set():

            messages = consumer.poll(timeout_ms=1000)

            for records in messages.values():

                for message in records:

                    if message.value is None:
                        continue

                    try:

                        decoded = message.value.decode('utf-8').strip()

                        if not decoded:
                            continue

                        prediction_data = json.loads(decoded)

                        area = prediction_data.get("price_area")

                        if area in latest_predictions:

                            with prediction_lock:
                                latest_predictions[area] = prediction_data

                            print(
                                f"Received prediction for {area}: "
                                f"{prediction_data}"
                            )

                        else:
                            print(f"Unknown prediction area: {area}")

                    except Exception as e:
                        print(f"Error processing prediction message: {e}")

    except KafkaError as e:
        print(f"Kafka prediction error: {e}")

    except Exception as e:
        print(f"Prediction consumer error: {e}")

    finally:

        if consumer is not None:
            consumer.close()

        print("Prediction Kafka consumer stopped.")


# --------------------------------
# STARTUP
# --------------------------------

@app.on_event("startup")
async def startup_event():

    global consumer_thread, prediction_consumer_thread

    stop_event.clear()

    consumer_thread = Thread(
        target=consume_kafka,
        daemon=True
    )

    prediction_consumer_thread = Thread(
        target=consume_predictions,
        daemon=True
    )

    consumer_thread.start()
    prediction_consumer_thread.start()


# --------------------------------
# SHUTDOWN
# --------------------------------

@app.on_event("shutdown")
async def shutdown_event():

    stop_event.set()

    if consumer_thread is not None:
        consumer_thread.join(timeout=3)

    if prediction_consumer_thread is not None:
        prediction_consumer_thread.join(timeout=3)

    print("FastAPI shutting down.")


# --------------------------------
# LIVE WEATHER - REST
# --------------------------------

@app.get("/weather")
async def get_weather():

    with weather_lock:
        return latest_weather.copy()


# --------------------------------
# LIVE WEATHER - WEBSOCKET
# --------------------------------

@app.websocket("/ws/weather")
async def weather_websocket(websocket: WebSocket):

    await websocket.accept()

    print("Plotly client connected to weather WebSocket")

    last_weather = None

    try:

        while True:

            with weather_lock:
                weather_data = latest_weather.copy()

            if weather_data != last_weather:

                await websocket.send_json(weather_data)

                last_weather = weather_data

            await asyncio.sleep(0.5)

    except WebSocketDisconnect:
        print("Plotly client disconnected")

    except Exception as e:
        print(f"Weather WebSocket error: {e}")


# --------------------------------
# LIVE AI PREDICTIONS - REST
# --------------------------------

@app.get("/predictions")
async def get_predictions():

    with prediction_lock:
        return latest_predictions.copy()


# --------------------------------
# LIVE AI PREDICTIONS - WEBSOCKET
# --------------------------------

@app.websocket("/ws/predictions")
async def predictions_websocket(websocket: WebSocket):

    await websocket.accept()

    print("Plotly client connected to predictions WebSocket")

    last_predictions = None

    try:

        while True:

            with prediction_lock:
                predictions = latest_predictions.copy()

            if predictions != last_predictions:

                await websocket.send_json(predictions)

                last_predictions = predictions

            await asyncio.sleep(0.5)

    except WebSocketDisconnect:
        print("Plotly client disconnected from predictions")

    except Exception as e:
        print(f"Prediction WebSocket error: {e}")


# --------------------------------
# HISTORICAL DATA - PHOENIX / HBASE
# --------------------------------

@app.get("/historical")
def get_historical(
    limit: int = Query(default=1000, ge=1, le=10000)
):

    connection = None
    cursor = None

    try:

        connection = get_phoenix_connection()
        cursor = connection.cursor()

        cursor.execute("""
            SELECT
                ROWKEY,
                "measurements"."temperature",
                "measurements"."humidity"
            FROM "weather"
            ORDER BY ROWKEY
            LIMIT ?
        """, (limit,))

        rows = cursor.fetchall()

        records = []

        for row in rows:

            records.append({
                "location": row[0],
                "temperature": float(row[1]) if row[1] is not None else None,
                "humidity": float(row[2]) if row[2] is not None else None
            })

        return {
            "count": len(records),
            "records": records
        }

    except Exception as e:

        raise HTTPException(
            status_code=500,
            detail=f"Phoenix query failed: {str(e)}"
        )

    finally:

        if cursor:
            cursor.close()

        if connection:
            connection.close()


# --------------------------------
# ELECTRICITY PRICES
# --------------------------------

@app.get("/electricity")
def get_electricity(
    from_date: datetime = Query(alias="from"),
    to_date: datetime = Query(alias="to"),
    area: str = "DK1"
):

    connection = None
    cursor = None

    try:

        if to_date <= from_date:
            raise HTTPException(
                status_code=400,
                detail="'to' must be later than 'from'"
            )

        connection = get_phoenix_connection()
        cursor = connection.cursor()

        cursor.execute("""
            SELECT
                TIMEUTC,
                PRICEAREA,
                DAYAHEADPRICEEUR,
                DAYAHEADPRICEDKK
            FROM ENERGINET_PRICES
            WHERE TIMEUTC >= ?
              AND TIMEUTC < ?
              AND PRICEAREA = ?
            ORDER BY TIMEUTC
        """, (from_date, to_date, area))

        rows = cursor.fetchall()

        records = [
            {
                "timestamp": row[0].isoformat() if row[0] else None,
                "price_area": row[1],
                "price_eur": float(row[2]) if row[2] is not None else None,
                "price_dkk": float(row[3]) if row[3] is not None else None
            }
            for row in rows
        ]

        return {
            "count": len(records),
            "records": records
        }

    except HTTPException:
        raise

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    finally:

        if cursor:
            cursor.close()

        if connection:
            connection.close()


# --------------------------------
# ENERGY PRODUCTION AND CONSUMPTION
# --------------------------------

@app.get("/production")
def get_production(
    from_date: datetime = Query(alias="from"),
    to_date: datetime = Query(alias="to"),
    area: str = "DK1"
):

    connection = None
    cursor = None

    try:

        if to_date <= from_date:
            raise HTTPException(
                status_code=400,
                detail="'to' must be later than 'from'"
            )

        connection = get_phoenix_connection()
        cursor = connection.cursor()

        cursor.execute("""
            SELECT
                HOURUTC,
                PRICEAREA,
                CENTRALPOWERMWH,
                LOCALPOWERMWH,
                COMMERCIALPOWERMWH,
                LOCALPOWERSELFCONMWH,
                OFFSHOREWINDLT100MW_MWH,
                OFFSHOREWINDGE100MW_MWH,
                ONSHOREWINDLT50KW_MWH,
                ONSHOREWINDGE50KW_MWH,
                HYDROPOWERMWH,
                SOLARPOWLT10KW_MWH,
                SOLARPOWGE10LT40KW_MWH,
                SOLARPOWGE40KW_MWH,
                SOLARPOWERSELFCONMWH,
                GROSSCONSUMPTIONMWH,
                POWERTOHEATMWH
            FROM ENERGINET_PRODUCTION
            WHERE HOURUTC >= ?
              AND HOURUTC < ?
              AND PRICEAREA = ?
            ORDER BY HOURUTC
        """, (from_date, to_date, area))

        rows = cursor.fetchall()

        records = [

            {
                "timestamp": row[0].isoformat() if row[0] else None,
                "price_area": row[1],
                "central_power_mwh": row[2],
                "local_power_mwh": row[3],
                "commercial_power_mwh": row[4],
                "local_power_self_consumption_mwh": row[5],
                "offshore_wind_lt100mw_mwh": row[6],
                "offshore_wind_ge100mw_mwh": row[7],
                "onshore_wind_lt50kw_mwh": row[8],
                "onshore_wind_ge50kw_mwh": row[9],
                "hydro_power_mwh": row[10],
                "solar_power_lt10kw_mwh": row[11],
                "solar_power_ge10_lt40kw_mwh": row[12],
                "solar_power_ge40kw_mwh": row[13],
                "solar_power_self_consumption_mwh": row[14],
                "gross_consumption_mwh": row[15],
                "power_to_heat_mwh": row[16]
            }

            for row in rows
        ]

        return {
            "count": len(records),
            "records": records
        }

    except HTTPException:
        raise

    except Exception as e:

        raise HTTPException(
            status_code=500,
            detail=f"Production query failed: {str(e)}"
        )

    finally:

        if cursor:
            cursor.close()

        if connection:
            connection.close()


# --------------------------------
# COMBINED ENERGY AND WEATHER DATA
# --------------------------------

@app.get("/energy-weather")
def get_energy_weather(
    from_date: datetime = Query(alias="from"),
    to_date: datetime = Query(alias="to"),
    area: str = "DK1"
):

    connection = None
    cursor = None

    try:

        if to_date <= from_date:
            raise HTTPException(
                status_code=400,
                detail="'to' must be later than 'from'"
            )

        connection = get_phoenix_connection()
        cursor = connection.cursor()

        cursor.execute("""
            SELECT
                HOURUTC,
                PRICEAREA,
                AVGPRICEDKK,
                AVGPRICEEUR,
                GROSSCONSUMPTIONMWH,
                WINDPRODUCTIONMWH,
                SOLARPRODUCTIONMWH,
                TEMPERATUREC,
                WINDSPEEDMS
            FROM ENERGY_WEATHER
            WHERE HOURUTC >= ?
              AND HOURUTC < ?
              AND PRICEAREA = ?
            ORDER BY HOURUTC
        """, (from_date, to_date, area))

        rows = cursor.fetchall()

        records = []

        for row in rows:

            records.append({

                "timestamp": row[0].isoformat() if row[0] else None,
                "price_area": row[1],

                "price_dkk": float(row[2]) if row[2] is not None else None,
                "price_eur": float(row[3]) if row[3] is not None else None,

                "gross_consumption_mwh": float(row[4]) if row[4] is not None else None,
                "wind_production_mwh": float(row[5]) if row[5] is not None else None,
                "solar_production_mwh": float(row[6]) if row[6] is not None else None,

                "temperature_c": float(row[7]) if row[7] is not None else None,
                "wind_speed_ms": float(row[8]) if row[8] is not None else None

            })

        return {
            "count": len(records),
            "records": records
        }

    except HTTPException:
        raise

    except Exception as e:

        raise HTTPException(
            status_code=500,
            detail=f"Energy-weather query failed: {str(e)}"
        )

    finally:

        if cursor:
            cursor.close()

        if connection:
            connection.close()


# --------------------------------
# ROOT
# --------------------------------

@app.get("/")
async def root():

    return {
        "message": "Big Data REST Service is running"
    }


# --------------------------------
# CONSUME WEATHER DATA
# --------------------------------

@app.get("/consume_weather")
async def consume_weather():

    return await get_weather()


# --------------------------------
# CONSUME PREDICTIONS DATA
# --------------------------------

@app.get("/consume_predictions")
async def consume_predictions_endpoint():

    return await get_predictions()


# --------------------------------
# CONSUME HISTORICAL DATA
# --------------------------------

@app.get("/consume_historical")
async def consume_historical(
    limit: int = Query(default=1000, ge=1, le=10000)
):

    return get_historical(limit)


# --------------------------------
# RUN APPLICATION
# --------------------------------

if __name__ == "__main__":

    import uvicorn

    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8000,
        timeout_graceful_shutdown=5
    )