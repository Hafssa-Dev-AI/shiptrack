import json
import time                              # to pause between messages
from datetime import datetime, timezone  # to get the current time
from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": "localhost:9092"})
lon = -5.50                              # starting longitude

try:
    while True:                          # run until Ctrl+C
        lon += 0.001                     # move the ship a little to the east
        ship = {"mmsi": 242123000, "ship_name": "ATLAS",
                "event_time": datetime.now(timezone.utc).isoformat(),  # time of this position
                "lat": 35.95, "lon": round(lon, 3), "speed": 10.0, "heading": 90}

        producer.produce("ais.positions", key=str(ship["mmsi"]), value=json.dumps(ship))
        producer.poll(0)                 # let the library handle delivery events
        print("sent", ship["lon"])
        time.sleep(1)                    # wait 1 second
except KeyboardInterrupt:
    print("stopping")
finally:
    producer.flush()                     # send anything still waiting
