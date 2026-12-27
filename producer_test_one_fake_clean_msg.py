import json                            # to turn a Python dictionary into JSON text
from confluent_kafka import Producer   # Kafka client library

# connect to the Kafka broker running in Docker
producer = Producer({"bootstrap.servers": "localhost:9092"})

# one fake ship position, already clean
ship = {"mmsi": 242123000, "ship_name": "ATLAS", "event_time": "2026-12-26T10:00:00Z",
        "lat": 35.95, "lon": -5.50, "speed": 0.0, "heading": None}

producer.produce("ais.positions",          # topic
                 key=str(ship["mmsi"]),    # same ship -> same partition
                 value=json.dumps(ship))   # the message itself
producer.flush()                           # wait until Kafka has received it
print("sent")
