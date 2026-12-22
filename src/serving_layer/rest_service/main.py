from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect, Query
from kafka import KafkaConsumer
from kafka.errors import KafkaError
import phoenixdb
import json
import asyncio
from datetime import datetime
from threading import Thread, Lock, Event

app = FastAPI(title="Big Data REST Service")


# --------------------------------
# GLOBAL VARIABLES
# --------------------------------

latest_weather = None

weather_lock = Lock()
stop_event = Event()

consumer_thread = None


# --------------------------------
# PHOENIX CONNECTION
# --------------------------------

PHOENIX_URL = "http://192.168.87.173:8765/"


def get_phoenix_connection():
    return phoenixdb.connect(
        PHOENIX_URL,
        autocommit=True
    )


# --------------------------------
# KAFKA CONSUMER
# --------------------------------

def consume_kafka():
    global latest_weather

    consumer = KafkaConsumer(
        'weather',
        bootstrap_servers='192.168.87.173:9092',
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id='weather-group'
    )

    print("Kafka consumer started. Listening to topic: weather")

    try:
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

                        except json.JSONDecodeError:
                            print(f"Non-JSON Kafka message: {decoded}")
                            weather_data = decoded

                        with weather_lock:
                            latest_weather = weather_data

                        print(f"Received Kafka message: {weather_data}")

                    except Exception as e:
                        print(f"Error processing Kafka message: {e}")

    except KafkaError as e:
        print(f"Kafka error: {e}")

    finally:
        consumer.close()
        print("Kafka consumer stopped.")


# --------------------------------
# STARTUP
# --------------------------------

@app.on_event("startup")
async def startup_event():
    global consumer_thread

    stop_event.clear()

    consumer_thread = Thread(
        target=consume_kafka,
        daemon=True
    )

    consumer_thread.start()


# --------------------------------
# SHUTDOWN
# --------------------------------

@app.on_event("shutdown")
async def shutdown_event():
    stop_event.set()

    if consumer_thread is not None:
        consumer_thread.join(timeout=3)

    print("FastAPI shutting down.")


# --------------------------------
# LIVE WEATHER - REST
# --------------------------------

@app.get("/weather")
async def get_weather():

    with weather_lock:

        if latest_weather is None:
            raise HTTPException(
                status_code=404,
                detail="No weather data received from Kafka yet"
            )

        return latest_weather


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
                weather_data = latest_weather

            if weather_data is not None and weather_data != last_weather:

                await websocket.send_json(weather_data)

                last_weather = weather_data

            await asyncio.sleep(0.5)

    except WebSocketDisconnect:
        print("Plotly client disconnected")

    except Exception as e:
        print(f"WebSocket error: {e}")


# --------------------------------
# LIVE AI PREDICTIONS
# --------------------------------

@app.get("/predictions")
async def get_predictions():

    return {
        "predicted_temperature": 20.5,
        "confidence": 0.94,
        "timestamp": datetime.now().isoformat(),
        "info": "Here goes livefeed from ai"
    }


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

        cursor.execute(f"""
            SELECT
                ROWKEY,
                "measurements"."temperature",
                "measurements"."humidity"
            FROM "weather"
            ORDER BY ROWKEY
            LIMIT {limit}
        """)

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
# Electricity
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
                "price_eur": row[2],
                "price_dkk": row[3]
            }
            for row in rows
        ]

        return {
            "count": len(records),
            "records": records
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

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
async def consume_predictions():

    return await get_predictions()


# --------------------------------
# CONSUME HISTORICAL DATA
# --------------------------------

@app.get("/consume_historical")
async def consume_historical(limit: int = Query(default=1000, ge=1, le=10000)):

    return get_historical(limit)


# --------------------------------
# RUN APPLICATION
# --------------------------------

if __name__ == "__main__":

    import uvicorn

    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8000
    )
