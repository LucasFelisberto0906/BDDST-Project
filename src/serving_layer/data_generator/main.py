import random
from datetime import datetime, timedelta
import os

TARGET_SIZE = 450 * 1024 * 1024  # 450 MiB per file

def generate_weather():
    filename = "weather_history.csv"
    timestamp = datetime(2026, 1, 1)

    with open(filename, "w") as f:
        f.write("timestamp,temperature,humidity,wind_speed,pressure\n")

        while f.tell() < TARGET_SIZE:
            temperature = round(random.uniform(-5, 35), 2)
            humidity = round(random.uniform(20, 100), 2)
            wind = round(random.uniform(0, 20), 2)
            pressure = round(random.uniform(980, 1030), 2)

            f.write(
                f"{timestamp.isoformat()},"
                f"{temperature},{humidity},{wind},{pressure}\n"
            )

            timestamp += timedelta(seconds=10)

    print(f"Generated {filename}: {os.path.getsize(filename) / 1024**2:.1f} MiB")


def generate_predictions():
    filename = "predictions_history.csv"
    timestamp = datetime(2026, 1, 1)

    with open(filename, "w") as f:
        f.write("timestamp,predicted_temperature,actual_temperature,confidence\n")

        while f.tell() < TARGET_SIZE:
            actual = random.uniform(-5, 35)
            predicted = actual + random.uniform(-3, 3)
            confidence = random.uniform(0.75, 0.99)

            f.write(
                f"{timestamp.isoformat()},"
                f"{predicted:.2f},{actual:.2f},{confidence:.3f}\n"
            )

            timestamp += timedelta(seconds=10)

    print(f"Generated {filename}: {os.path.getsize(filename) / 1024**2:.1f} MiB")


generate_weather()
generate_predictions()
