import csv
import os
import sys
from datetime import datetime

import phoenixdb

PHOENIX_URL = os.getenv(
    "PHOENIX_URL",
    "http://phoenix-queryserver:8765/"
)

CSV_PATH = "/tmp/energy_weather.csv"
BATCH_SIZE = 500
LIMIT = int(sys.argv[1]) if len(sys.argv) > 1 else 0

SQL = """
UPSERT INTO ENERGY_WEATHER (
    PRICEAREA,
    HOURUTC,
    AVGPRICEDKK,
    AVGPRICEEUR,
    GROSSCONSUMPTIONMWH,
    WINDPRODUCTIONMWH,
    SOLARPRODUCTIONMWH,
    TEMPERATUREC,
    WINDSPEEDMS
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
"""

connection = phoenixdb.connect(
    PHOENIX_URL,
    autocommit=False
)

cursor = connection.cursor()
count = 0

try:
    with open(CSV_PATH, newline="", encoding="utf-8") as file:
        reader = csv.reader(file)

        for row in reader:
            if len(row) != 9:
                raise ValueError(f"Invalid record: {row}")

            values = (
                row[0],
                datetime.fromisoformat(row[1]),
                *[float(value) if value else None
                  for value in row[2:]]
            )

            cursor.execute(SQL, values)
            count += 1

            if count % BATCH_SIZE == 0:
                connection.commit()
                print(f"Committed {count} records")

            if LIMIT > 0 and count >= LIMIT:
                break

    connection.commit()
    print(f"Successfully loaded {count} records")

except Exception:
    connection.rollback()
    raise

finally:
    cursor.close()
    connection.close()