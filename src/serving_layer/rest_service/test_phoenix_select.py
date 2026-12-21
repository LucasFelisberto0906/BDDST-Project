import phoenixdb

url = "http://192.168.87.173:8765/"

connection = phoenixdb.connect(url, autocommit=True)
cursor = connection.cursor()

cursor.execute("""
    SELECT
        ROWKEY,
        "measurements"."temperature",
        "measurements"."humidity"
    FROM "weather"
""")

for row in cursor.fetchall():
    print(row)

cursor.close()
connection.close()
