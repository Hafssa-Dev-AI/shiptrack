import asyncio                  # lets Python wait for messages from the network
import json                     # converts between JSON text and Python dictionaries
import os                       # reads environment variables, such as the token
import websockets               # keeps a connection open to receive live data
from dotenv import load_dotenv  # loads the variables written in .env
from confluent_kafka import Producer  # sends messages to Kafka

load_dotenv()                   # read the .env file now

URL = "wss://ais.openwaters.io/v0/stream"  # address of the Open Waters live stream
producer = Producer({"bootstrap.servers": "localhost:9092"})  # connect to Kafka


async def main():                                        # main function (async = can wait)
    subscription = {                                     # what we ask Open Waters for
        "APIKey": os.environ["AISSTREAM_API_KEY"],       # your Open Waters token, from .env
        "BoundingBoxes": [[[35.5, -6.5], [36.5, -4.5]]], # area: two [lat, lon] corners (Gibraltar)
        "FilterMessageTypes": ["PositionReport"],        # we only want positions
    }

    async with websockets.connect(URL) as ws:            # open the connection
        await ws.send(json.dumps(subscription))          # send our request as JSON text

        async for message in ws:                         # repeat for every message received
            raw = json.loads(message)                    # JSON text -> Python dictionary

            if "MetaData" not in raw:                    # not a ship message (e.g. server notice)
                print(raw)                               # show it, it may explain an error
                continue                                 # skip to the next message

            meta = raw["MetaData"]                       # ship ID, name and time
            body = raw["Message"]["PositionReport"]      # position, speed and direction
            speed = body["Sog"]                          # speed in knots
            heading = body["TrueHeading"]                # direction in degrees

            event = {                                    # our clean, flat message
                "mmsi": meta["MMSI"],                    # ship ID
                "ship_name": meta.get("ShipName", "").strip() or None,  # no extra spaces; empty -> None
                "event_time": meta["time_utc"][:19].replace(" ", "T") + "Z",  # ISO 8601 time
                "lat": body["Latitude"],                 # north/south position
                "lon": body["Longitude"],                # east/west position
                "speed": speed if speed < 102.3 else None,        # 102.3 = not available
                "heading": heading if heading != 511 else None,   # 511 = not available
            }

            # True only if the position exists on Earth
            valid = -90 <= event["lat"] <= 90 and -180 <= event["lon"] <= 180
            topic = "ais.positions" if valid else "ais.dlq"  # bad data goes to the dead-letter queue

            producer.produce(topic,                      # which topic to write to
                             key=str(event["mmsi"]),     # same ship -> same partition
                             value=json.dumps(event))    # the message as JSON text
            producer.poll(0)                             # handle delivery events without waiting
            print(topic, event["mmsi"], event["ship_name"])  # show progress


try:
    asyncio.run(main())         # start the program
except KeyboardInterrupt:       # you pressed Ctrl+C
    print("stopping")
finally:
    producer.flush()            # send any waiting messages before exiting
