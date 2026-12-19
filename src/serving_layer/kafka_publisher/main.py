from kafka import KafkaProducer
import json
from datetime import datetime
import time

# Create a Kafka producer
producer = KafkaProducer(bootstrap_servers='localhost:9092')

# Initialize temperature value
temperature = 18.5

# Define the topic to send to
topic = 'test'

while True:
    # Create a dictionary with the data
    data = {
        "temperature": temperature,
        "humidity": 65,
        "wind_speed": 4.2,
        "timestamp": datetime.now().isoformat()
    }

    # Convert the dictionary to a JSON string
    json_string = json.dumps(data)

    # Send the JSON string to Kafka
    producer.send(topic, json_string.encode('utf-8'))

    # Increment or decrement the temperature
    if temperature < 20.0:
        temperature += 0.1
    else:
        temperature -= 0.1

    # Make sure all messages are sent
    producer.flush()

    #sleep abit
    time.sleep(3)
