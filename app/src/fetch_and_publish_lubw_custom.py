import os

import pandas as pd
from ual.logging import get_logger
from ual.mqtt.mqtt_client import MQTTClient

import time

from app.src.utils import (
    convert_timestamps,
    convert_values,
    fetch_station_data,
    get_config,
    to_publishable_records,
)


def to_api_window(start: pd.Timestamp, end: pd.Timestamp) -> tuple[str, str, int, int]:
    """Fenster aus Stundenanfaengen -> v4-Parameter.

    v4 adressiert eine Stunde ueber ihr Ende, d.h. Stundenanfang h -> time = h + 1.
    Voraussetzung: die Timestamps liegen bereits auf der MEZ-Achse (+01:00).
    """
    return (
        start.strftime("%Y-%m-%d"),
        end.strftime("%Y-%m-%d"),
        start.hour + 1,
        end.hour + 1,
    )


def main(mqtt_client: MQTTClient) -> None:
    logging = get_logger("lubw_client.fetch_and_publish_lubw_custom.py")

    start_time_str = "2026-11-20T00:00:00+01:00"
    end_time_str = "2026-12-01T07:00:00+01:00"
    date_range = pd.date_range(start=start_time_str, end=end_time_str, freq="h")
    station_components = get_config("./stations.yaml")

    chunk_size = 100
    chunks = [
        date_range[i : i + chunk_size] for i in range(0, len(date_range), chunk_size)
    ]

    logging.info(f"start fetching lubw data from {start_time_str} to {end_time_str}")

    for chunk in chunks:
        date_from, date_to, time_from, time_to = to_api_window(chunk[0], chunk[-1])
        for station, components in station_components.items():
            station_data = fetch_station_data(
                station, components, date_from, date_to, time_from, time_to
            )

            if station_data is None:
                logging.error(f"No data received from station: {station}")
                continue

            station_data = convert_timestamps(station_data)
            station_data = convert_values(station_data)
            for element in to_publishable_records(station_data):
                mqtt_client.publish_data(element, f"sensors/lubw-hour/{station}")

    mqtt_client.stop()
    logging.info("Finished data")


if __name__ == "__main__":
    mqtt_client: MQTTClient = MQTTClient(
        os.getenv("MQTT_SERVER"),
        int(os.getenv("MQTT_PORT")),
        os.getenv("MQTT_USERNAME"),
        os.getenv("MQTT_PASSWORD"),
    )
    main(mqtt_client)
