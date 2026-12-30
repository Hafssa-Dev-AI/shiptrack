import json
import math
import os
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

import pandas as pd
import streamlit as st
from confluent_kafka import Consumer, KafkaError, KafkaException


PORTS = {
    "Tanger Med": (35.89, -5.50),
    "Casablanca": (33.60, -7.62),
    "Agadir": (30.42, -9.61),
}
STOPPED_WINDOW = timedelta(minutes=10)
LIVE_WINDOW = timedelta(minutes=15)
MAX_MESSAGES_PER_REFRESH = 500

st.set_page_config(
    page_title="ShipTrack — Live Maritime Monitor",
    page_icon="🚢",
    layout="wide",
)

st.markdown(
    """
    <style>
    .stApp { background: #f4f7fb; }
    [data-testid="stHeader"] { background: rgba(244, 247, 251, 0.9); }
    [data-testid="stSidebar"] { background: #ffffff; }
    .block-container { padding-top: 1.5rem; }
    div[data-testid="stMetric"] {
        background: #ffffff;
        border: 1px solid #e2e8f0;
        border-radius: 12px;
        padding: 16px 18px;
        box-shadow: 0 2px 8px rgba(15, 23, 42, 0.04);
    }
    </style>
    """,
    unsafe_allow_html=True,
)


def nearest_port(lat: float, lon: float) -> str:
    def distance(coords: tuple) -> float:
        port_lat, port_lon = coords
        lat1, lat2 = math.radians(lat), math.radians(port_lat)
        delta_lat = lat2 - lat1
        delta_lon = math.radians(port_lon - lon)
        value = (
            math.sin(delta_lat / 2) ** 2
            + math.cos(lat1) * math.cos(lat2) * math.sin(delta_lon / 2) ** 2
        )
        return 2 * math.atan2(math.sqrt(value), math.sqrt(1 - value))

    return min(PORTS, key=lambda name: distance(PORTS[name]))


def parse_event(value: bytes) -> Optional[Dict[str, Any]]:
    if not isinstance(value, bytes):
        return None

    try:
        event = json.loads(value.decode("utf-8"))
        mmsi = int(event["mmsi"])
        lat = float(event["lat"])
        lon = float(event["lon"])
        event_time = datetime.fromisoformat(
            str(event["event_time"]).replace("Z", "+00:00")
        )
        speed_value = event.get("speed")
        speed = None if speed_value is None else float(speed_value)
    except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError, ValueError):
        return None

    if event_time.tzinfo is None:
        event_time = event_time.replace(tzinfo=timezone.utc)
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        return None
    if speed is not None and (not math.isfinite(speed) or speed < 0):
        speed = None

    return {
        "mmsi": mmsi,
        "ship_name": str(event.get("ship_name") or "").strip() or "Unknown",
        "event_time": event_time.astimezone(timezone.utc),
        "lat": lat,
        "lon": lon,
        "speed": speed,
    }


def get_consumer() -> Consumer:
    if "kafka_consumer" not in st.session_state:
        bootstrap_servers = os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        )
        st.session_state.kafka_consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": "shiptrack-dashboard-" + str(uuid.uuid4()),
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        st.session_state.kafka_consumer.subscribe(["ais.positions"])
    return st.session_state.kafka_consumer


def status_for(mmsi: int, now: datetime) -> str:
    recent_positions = [
        (timestamp, speed)
        for timestamp, speed in st.session_state.position_history.get(mmsi, [])
        if now - timestamp <= STOPPED_WINDOW
    ]
    st.session_state.position_history[mmsi] = recent_positions
    known_speeds = [speed for _, speed in recent_positions if speed is not None]
    if len(recent_positions) >= 3 and known_speeds and max(known_speeds) < 0.5:
        return "Stopped"
    return "Active"


def read_new_messages(consumer: Consumer) -> None:
    for index in range(MAX_MESSAGES_PER_REFRESH):
        message = consumer.poll(0.25 if index == 0 else 0)
        if message is None:
            break
        if message.error():
            if message.error().code() != KafkaError._PARTITION_EOF:
                st.session_state.kafka_error = str(message.error())
            continue

        event = parse_event(message.value())
        if event is None:
            st.session_state.invalid_messages += 1
            continue

        mmsi = event["mmsi"]
        history = st.session_state.position_history.setdefault(mmsi, [])
        history.append((event["event_time"], event["speed"]))
        st.session_state.vessels[mmsi] = event
        st.session_state.kafka_error = None


for key, default in (
    ("vessels", {}),
    ("position_history", {}),
    ("invalid_messages", 0),
    ("kafka_error", None),
):
    if key not in st.session_state:
        st.session_state[key] = default

st.title("🚢 ShipTrack — Live Maritime Monitor")
st.caption("Real-time vessel positions from the AIS Kafka stream")

with st.sidebar:
    st.header("Filters & Controls")
    selected_port = st.selectbox("Port", ["All Ports", *PORTS.keys()])
    auto_refresh = st.toggle("Auto-refresh (5 seconds)", value=True)
    show_active = st.checkbox("Active ships", value=True)
    show_stopped = st.checkbox("Stopped ships", value=True)
    st.divider()
    st.caption("Source: Kafka · ais.positions")
    st.caption("Nearest port is estimated from each vessel's coordinates.")

@st.fragment(run_every="5s" if auto_refresh else None)
def render_dashboard() -> None:
    try:
        kafka_consumer = get_consumer()
        read_new_messages(kafka_consumer)
    except KafkaException as error:
        st.error(f"Cannot read AIS positions from Kafka: {error}")
        st.info(
            "Start the Docker services and the producer, then open this dashboard again."
        )
        return

    if st.session_state.kafka_error:
        st.warning(f"Kafka stream issue: {st.session_state.kafka_error}")

    now = datetime.now(timezone.utc)
    live_vessels = [
        vessel
        for vessel in st.session_state.vessels.values()
        if now - vessel["event_time"] <= LIVE_WINDOW
    ]
    for vessel in live_vessels:
        vessel["port"] = nearest_port(vessel["lat"], vessel["lon"])
        vessel["status"] = status_for(vessel["mmsi"], now)

    port_vessels = [
        vessel
        for vessel in live_vessels
        if selected_port == "All Ports" or vessel["port"] == selected_port
    ]
    visible_vessels = [
        vessel
        for vessel in port_vessels
        if (vessel["status"] == "Active" and show_active)
        or (vessel["status"] == "Stopped" and show_stopped)
    ]

    active_count = sum(vessel["status"] == "Active" for vessel in port_vessels)
    stopped_count = sum(vessel["status"] == "Stopped" for vessel in port_vessels)
    speeds = [
        vessel["speed"] for vessel in port_vessels if vessel["speed"] is not None
    ]
    average_speed = sum(speeds) / len(speeds) if speeds else 0.0

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Total Ships", len(port_vessels))
    col2.metric("Active Ships", active_count)
    col3.metric("Stopped Ships", stopped_count)
    col4.metric("Average Speed", f"{average_speed:.1f} kn")

    st.subheader("Live Ship Positions")
    if visible_vessels:
        map_data = pd.DataFrame(
            [{"lat": vessel["lat"], "lon": vessel["lon"]} for vessel in visible_vessels]
        )
        st.map(map_data, color="#16a579", use_container_width=True)
    else:
        st.info("No recent vessel positions match these filters.")

    left, right = st.columns([1, 1.25])
    with left:
        st.subheader("Ships by Port")
        counts_by_port = {
            port: sum(vessel["port"] == port for vessel in live_vessels)
            for port in PORTS
        }
        chart_data = pd.DataFrame(
            [{"Port": port, "Ships": count} for port, count in counts_by_port.items()]
        ).set_index("Port")
        st.bar_chart(chart_data, color="#2b82bd", use_container_width=True)

    with right:
        st.subheader("Live Ship Details")
        table_rows = [
            {
                "MMSI": vessel["mmsi"],
                "Ship": vessel["ship_name"],
                "Port": vessel["port"],
                "Speed (kn)": (
                    f'{vessel["speed"]:.1f}' if vessel["speed"] is not None else "—"
                ),
                "Status": vessel["status"],
                "Last Updated (UTC)": vessel["event_time"].strftime("%H:%M:%S"),
            }
            for vessel in sorted(
                visible_vessels, key=lambda item: item["event_time"], reverse=True
            )
        ]
        if table_rows:
            st.dataframe(table_rows, hide_index=True, use_container_width=True)
        else:
            st.caption("Ship details will appear when AIS messages arrive.")

    if st.session_state.invalid_messages:
        st.caption(f"Ignored invalid AIS messages: {st.session_state.invalid_messages}")

    if auto_refresh:
        st.caption("Live view refreshes every 5 seconds.")


render_dashboard()
