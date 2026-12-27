import json
import random                            # to pick ships and speeds at random
import time
from datetime import datetime, timezone
from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": "localhost:9092"})

# our fake fleet: 5 ships, each with its own ID, position and speed
ships = []
for i in range(5):
    ships.append({"mmsi": 999000000 + i,
                  "ship_name": f"SIM-{i}",
                  "lat": random.uniform(35.8, 36.1),   # around Gibraltar
                  "lon": random.uniform(-6.0, -5.0),
                  # the first ship stays stopped, to test alerts later
                  "speed": 0.0 if i == 0 else round(random.uniform(5, 18), 1),
                  "heading": 90})                      # all sail east

try:
    while True:
        ship = random.choice(ships)          # pick one ship
        ship["lon"] += ship["speed"] * 0.0001  # faster ship moves more (simplified)
        event = {**ship, "event_time": datetime.now(timezone.utc).isoformat()}  # copy + time

        producer.produce("ais.positions", key=str(event["mmsi"]), value=json.dumps(event))
        producer.poll(0)
        print(event["ship_name"], event["speed"], round(event["lon"], 4))
        time.sleep(1)
except KeyboardInterrupt:
    print("stopping")
finally:
    producer.flush()
