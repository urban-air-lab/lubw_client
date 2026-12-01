import os

from apscheduler.schedulers.blocking import BlockingScheduler
from ual.logging import get_logger
from ual.mqtt.mqtt_client import MQTTClient

from app.src.utils import (
    convert_timestamps,
    convert_values,
    fetch_station_data,
    get_config,
    get_timestamps_with_offset,
)

logging = get_logger("lubw_client.fetch_and_publish_lubw_hourly.py")


def main(mqtt_client: MQTTClient, station_components):
    date_from, date_to, time_from, time_to = get_timestamps_with_offset()

    for station, components in station_components.items():
        station_data = fetch_station_data(
            station, components, date_from, date_to, time_from, time_to
        )

        if station_data is None:
            logging.error(f"No data received from station: {station}")
            continue

        station_data = convert_timestamps(station_data)
        station_data = convert_values(station_data)
        station_data["datetime"] = station_data["datetime"].astype(str)
        station_data = station_data.to_dict(orient="records")
        for element in station_data:
            mqtt_client.publish_data(element, f"sensors/lubw-hour/{station}")


if __name__ == "__main__":
    station_components = get_config("./stations.yaml")
    mqtt_client: MQTTClient = MQTTClient(
        os.getenv("MQTT_SERVER"),
        int(os.getenv("MQTT_PORT")),
        os.getenv("MQTT_USERNAME"),
        os.getenv("MQTT_PASSWORD"),
    )

    scheduler = BlockingScheduler()
    scheduler.add_job(main, "cron", minute=0, args=[mqtt_client, station_components])
    logging.info("Starting scheduler...")
    scheduler.start()
