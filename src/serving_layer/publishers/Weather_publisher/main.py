from kafka import KafkaProducer
import json
import time

# Create Kafka producer
producer = KafkaProducer(
    bootstrap_servers='192.168.87.173:9092',
    value_serializer=lambda data: json.dumps(data).encode('utf-8')
)

# Sample data file
file_path = 'weather_processed_samples.jsonl'

# Kafka topic
topic = 'weather'

try:
    while True:
        with open(file_path, 'r') as file:

            for line in file:
                line = line.strip()

                if not line:
                    continue

                # Parse individual JSON record
                data = json.loads(line)

                # Publish record to Kafka
                producer.send(topic, data)

                print(f"Published weather data: {data}")

                # Simulate live feed
                time.sleep(3)

        # Ensure all messages are sent
        producer.flush()

        print("Finished reading sample. Restarting...")

except KeyboardInterrupt:
    print("Stopping publisher...")

finally:
    producer.flush()
    producer.close()
