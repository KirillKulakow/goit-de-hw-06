"""
Step 2. Simulate ONE sensor.

Each run = a new sensor with its own random ID.
To simulate several sensors, run the script in several terminals.

Optional profile argument sets the sensor's typical conditions:
    python 2_sensor_producer.py          # normal room (no alerts on average)
    python 2_sensor_producer.py hot      # ~42 °C        -> 104 "It's too hot"
    python 2_sensor_producer.py cold     # ~27 °C        -> 103 "It's too cold"
    python 2_sensor_producer.py wet      # ~70 % humidity -> 102 "It's too wet"
    python 2_sensor_producer.py dry      # ~30 % humidity -> 101 "It's too dry"

Why profiles: Spark averages readings over a 1-minute window. Purely random
values in a wide range average out to the middle of the range (~35 °C, ~50 %),
which is the "normal" zone, so alerts would almost never fire. A real sensor
also does not jump randomly: it fluctuates around the room's actual level.
"""
import json
import random
import sys
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

from configs import TOPIC_SENSORS, connection_kwargs

# Typical (base) temperature and humidity for each profile
PROFILES = {
    "normal": {"temperature": 35, "humidity": 50},
    "hot": {"temperature": 42, "humidity": 50},
    "cold": {"temperature": 27, "humidity": 50},
    "wet": {"temperature": 35, "humidity": 70},
    "dry": {"temperature": 35, "humidity": 30},
}
TEMPERATURE_NOISE = 3  # each reading = base ± noise
HUMIDITY_NOISE = 5

PROFILE = sys.argv[1] if len(sys.argv) > 1 else "normal"
if PROFILE not in PROFILES:
    sys.exit(f"Unknown profile '{PROFILE}'. Choose one of: {', '.join(PROFILES)}")
BASE = PROFILES[PROFILE]

# The ID stays constant during one run and changes on the next run
SENSOR_ID = random.randint(1000, 9999)
SEND_INTERVAL_SEC = 2

producer = KafkaProducer(
    **connection_kwargs(),
    # Kafka stores bytes, so dict -> JSON -> bytes
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda v: str(v).encode("utf-8"),
)

print(
    f"Sensor {SENSOR_ID} ({PROFILE}) started. "
    f"Sending to '{TOPIC_SENSORS}' (Ctrl+C to stop)"
)

try:
    i = 0
    while True:
        data = {
            "sensor_id": SENSOR_ID,
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "temperature": round(
                BASE["temperature"] + random.uniform(-TEMPERATURE_NOISE, TEMPERATURE_NOISE), 1
            ),
            "humidity": round(
                BASE["humidity"] + random.uniform(-HUMIDITY_NOISE, HUMIDITY_NOISE), 1
            ),
        }
        # key=sensor_id: all messages of one sensor go to the same partition,
        # so their order is preserved
        producer.send(TOPIC_SENSORS, key=SENSOR_ID, value=data)
        producer.flush()
        i += 1
        print(f"[{i}] sent: {data}")
        time.sleep(SEND_INTERVAL_SEC)
except KeyboardInterrupt:
    print(f"\nSensor {SENSOR_ID} stopped.")
finally:
    producer.close()
