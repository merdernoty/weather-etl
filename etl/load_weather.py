import argparse
import logging
from datetime import datetime
from typing import List, Tuple
from zoneinfo import ZoneInfo

import requests
import clickhouse_connect


API_URL = "https://api.open-meteo.com/v1/forecast"


def ensure_schema(client: clickhouse_connect.driver.Client) -> None:
    client.command("""
        CREATE DATABASE IF NOT EXISTS weather;
    """)
    client.command("""
        CREATE TABLE IF NOT EXISTS weather.weather_raw
        (
          city         LowCardinality(String),
          ts           DateTime('Europe/Moscow'),
          temperature  Float32,
          ingested_at  DateTime DEFAULT now()
        )
        ENGINE = MergeTree
        PARTITION BY toDate(ts)
        ORDER BY (city, ts);
    """)


def get_max_ts(client: clickhouse_connect.driver.Client, city: str) -> datetime:
    row = client.query(
        "SELECT max(ts) FROM weather.weather_raw WHERE city = %(city)s",
        parameters={"city": city}
    ).first_row
    return row[0] if row and row[0] is not None else datetime(1970, 1, 1)



def fetch_weather(lat: float, lon: float, tz: str) -> dict:
    params = {
        "latitude": lat,
        "longitude": lon,
        "hourly": "temperature_2m",
        "timezone": tz
    }
    resp = requests.get(API_URL, params=params, timeout=30)
    resp.raise_for_status()
    return resp.json()


def transform(json_obj: dict, city: str, tz: str):
    times = json_obj["hourly"]["time"]               # 'YYYY-MM-DDTHH:MM' (naive)
    temps = json_obj["hourly"]["temperature_2m"]
    tzinfo = ZoneInfo(tz)

    rows = []
    for t, temp in zip(times, temps):
        ts = datetime.fromisoformat(t).replace(tzinfo=tzinfo)
        rows.append((city, ts, float(temp)))
    return rows

def filter_new(rows, max_ts):
    return [r for r in rows if r[1] > max_ts]


def insert_rows(client: clickhouse_connect.driver.Client, rows: List[Tuple[str, datetime, float]]) -> int:
    if not rows:
        return 0
    client.insert(
        "weather.weather_raw",
        rows,
        column_names=["city", "ts", "temperature"]
    )
    return len(rows)


def main():
    parser = argparse.ArgumentParser(description="Load hourly weather into ClickHouse")
    parser.add_argument("--city", required=True, help="e.g. Moscow")
    parser.add_argument("--lat", type=float, required=True, help="e.g. 55.75")
    parser.add_argument("--lon", type=float, required=True, help="e.g. 37.61")
    parser.add_argument("--tz", default="Europe/Moscow")
    parser.add_argument("--ch-host", default="localhost")
    parser.add_argument("--ch-port", type=int, default=8123)
    parser.add_argument("--ch-user", default="default")
    parser.add_argument("--ch-password", default="")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    client = clickhouse_connect.get_client(
        host=args.ch_host, port=args.ch_port, username=args.ch_user, password=args.ch_password
    )

    ensure_schema(client)

    max_ts = get_max_ts(client, args.city)
    logging.info("max ts for %s: %s", args.city, max_ts.isoformat())

    data = fetch_weather(args.lat, args.lon, args.tz)
    rows_all = transform(data, args.city, args.tz)
    rows_new = filter_new(rows_all, max_ts)

    inserted = insert_rows(client, rows_new)
    logging.info("inserted %d new rows (total fetched %d)", inserted, len(rows_all))


if __name__ == "__main__":
    main()
