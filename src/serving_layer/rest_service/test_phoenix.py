import phoenixdb

url = "http://192.168.87.173:8765/"

connection = phoenixdb.connect(url, autocommit=True)
cursor = connection.cursor()

cursor.execute("""
    CREATE TABLE IF NOT EXISTS "weather" (
        ROWKEY VARCHAR NOT NULL PRIMARY KEY,
        "measurements"."temperature" VARCHAR,
        "measurements"."humidity" VARCHAR
    )
    COLUMN_ENCODED_BYTES=0
""")

print("Phoenix table mapping created!")

cursor.close()
connection.close()
