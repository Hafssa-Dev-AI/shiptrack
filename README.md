# ShipTrack

## Run (Windows, PowerShell)

Install first: [Docker Desktop](https://www.docker.com/products/docker-desktop/) (start it before running), [Python 3](https://www.python.org/downloads/) (tick "Add python.exe to PATH") and [Git](https://git-scm.com/download/win).

```powershell
# download the project and enter its folder
git clone https://github.com/Hafssa-Dev-AI/shiptrack.git
cd shiptrack

# start Kafka and create the topics
docker compose up -d

# create and activate the virtual environment
py -m venv .venv
.venv\Scripts\Activate.ps1

# install the libraries
pip install -r requirements.txt

# simulator (no token needed)
python producer.py
```

For real data, create a file named `.env` in the project folder containing
`AISSTREAM_API_KEY=your_openwaters_token`, then run `python live_producer.py`.

If activation says "running scripts is disabled", run this once, then activate again:

```powershell
Set-ExecutionPolicy -Scope CurrentUser RemoteSigned
```
## Run (fish shell)
```
docker compose up -d
python3 -m venv .venv
source .venv/bin/activate.fish
pip install -r requirements.txt
python live_producer.py    # real data, needs .env
python producer.py         # simulator, no token needed
```
`.env` must contain: AISSTREAM_API_KEY=your_openwaters_token

## Data for Spark (Person 2)
- Server: localhost:9092 (from Docker: kafka:29092)
- Topic `ais.positions`, key = mmsi, JSON values:
  mmsi, ship_name, event_time (ISO UTC), lat, lon, speed (knots), heading
- speed, heading and ship_name can be null
- Simulator messages have no null heading and use MMSI 999000000+

## Read the messages (consumers)

Keep the producer running, open a new terminal in the project folder, and run one of these. Press Ctrl+C to stop.

Good messages, with their partition and key:
```
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic ais.positions --property print.partition=true --property print.key=true
```

Rejected messages (dead-letter queue):
```
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic ais.dlq --from-beginning
```

The first consumer shows only new messages. Add `--from-beginning` to also see older ones.
The second may stay empty if no bad data has arrived.
