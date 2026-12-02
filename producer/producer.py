import argparse, json, random, time
import pandas as pd
from kafka import KafkaProducer

p = argparse.ArgumentParser()
p.add_argument("--file", default="../data/202609-divvy-tripdata/202609-divvy-tripdata.csv")
p.add_argument("--day", default="2026-09-15")  # e.g. 2026-09-15
p.add_argument("--topic", default="divvy-events")
p.add_argument("--speedup", type=float, default=600)  # 600 = 10 min of data per second
p.add_argument("--late-ratio", type=float, default=0.05)
p.add_argument("--late-ms", type=int, default=120_000)  # max extra delay, in event time
p.add_argument("--seed", type=int, default=42)
a = p.parse_args()

df = pd.read_csv(a.file, dtype=str).dropna(subset=["start_station_id", "end_station_id"])
df["started_at"] = pd.to_datetime(df["started_at"], format="mixed", utc=True)
df["ended_at"] = pd.to_datetime(df["ended_at"], format="mixed", utc=True)
df = df[(df["ended_at"] - df["started_at"]) < pd.Timedelta(hours=3)]
df = df[df["started_at"].dt.strftime("%Y-%m-%d") == a.day]

random.seed(a.seed)
events = []
for r in df.itertuples():
    for typ, station, t in (("departure", r.start_station_id, r.started_at),
                            ("arrival", r.end_station_id, r.ended_at)):
        ts = int(t.timestamp() * 1000)
        delay = random.randint(1, a.late_ms) if random.random() < a.late_ratio else 0
        events.append((ts + delay, {"type": typ, "station": station, "rideId": r.ride_id,
                                    "member": r.member_casual, "timestamp": ts}))
events.sort(key=lambda x: x[0])  # send order

max_ts = 0
out_of_order = 0
max_lateness = 0
for _, e in events:
    if e["timestamp"] < max_ts:
        out_of_order += 1
        max_lateness = max(max_lateness, max_ts - e["timestamp"])
    max_ts = max(max_ts, e["timestamp"])
print(f"{out_of_order} events out of order, max lateness {max_lateness / 1000:.0f} s")

producer = KafkaProducer(bootstrap_servers="localhost:9092")
prev = events[0][0]
for send_at, e in events:
    time.sleep(max(0, (send_at - prev) / 1000 / a.speedup))
    prev = send_at
    producer.send(a.topic, key=e["station"].encode(), value=json.dumps(e).encode())
producer.flush()
print(f"sent {len(events)} events")
