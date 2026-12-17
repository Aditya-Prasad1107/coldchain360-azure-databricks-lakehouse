# Databricks notebook source
# MAGIC %pip install azure-eventhub
# MAGIC

# COMMAND ----------

import json
import random
import time
from datetime import datetime, timezone, timedelta
from azure.eventhub import EventHubProducerClient, EventData

# COMMAND ----------

# 1. Fetch Send Credentials from Key Vault
send_conn_str = dbutils.secrets.get(scope="kv-coldchain", key="eh-send-conn-str")
eh_name = dbutils.secrets.get(scope="kv-coldchain", key="eh-name")

clean_send_conn_str = ";".join(
    part for part in send_conn_str.split(";") if not part.startswith("EntityPath=")
)


# COMMAND ----------

def produce_events():
    producer = EventHubProducerClient.from_connection_string(
    conn_str=clean_send_conn_str,
    eventhub_name=eh_name
    )

    vehicles = [f"VEH-{i:03d}" for i in range(1, 41)]
    sensors = [f"SNS-{i:03d}" for i in range(1, 41)]

    sent_count = 0
    target_count = 50
    last_payload = None

    print(f"Sending {target_count} telemetry events to '{eh_name}'...")

    with producer:
        while sent_count < target_count:
            batch = producer.create_batch()
            idx = random.randint(0, 39)
            
            # Every 10th message: inject a realistic anomaly (excursion, Fahrenheit unit, or duplicate)
            if sent_count > 0 and sent_count % 15 == 0 and last_payload:
                payload = last_payload.copy()  # Duplicate ping for Silver deduplication testing
            else:
                is_excursion = (sent_count % 7 == 0)
                use_fahrenheit = (sent_count % 5 == 0)
                
                temp_c = round(random.uniform(9.5, 14.5) if is_excursion else random.uniform(2.5, 6.8), 2)
                temp_val = round((temp_c * 9 / 5) + 32, 2) if use_fahrenheit else temp_c
                temp_unit = "F" if use_fahrenheit else "C"
                
                payload = {
                    "event_id": f"EVT-{int(time.time() * 1000)}-{sent_count:03d}",
                    "vehicle_id": vehicles[idx],
                    "sensor_id": sensors[idx],
                    "event_ts": datetime.now(timezone.utc).isoformat(),
                    "temperature": temp_val,
                    "temp_unit": temp_unit,
                    "humidity_pct": round(random.uniform(45.0, 75.0), 1),
                    "door_open": True if (is_excursion and sent_count % 14 == 0) else False,
                    "compressor_status": "FAULT" if (is_excursion and sent_count % 14 != 0) else "RUNNING",
                    "lat": round(random.uniform(12.85, 13.10), 6),
                    "lon": round(random.uniform(77.50, 77.75), 6),
                    "battery_v": round(random.uniform(11.8, 14.2), 2),
                }
                last_payload = payload

            batch.add(EventData(json.dumps(payload)))
            producer.send_batch(batch)
            sent_count += 1
            time.sleep(0.1)

    print(f"Done! Successfully streamed {sent_count} records to '{eh_name}'.")

# COMMAND ----------

produce_events()