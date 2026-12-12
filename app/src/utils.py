import inspect
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests
import yaml
from dotenv import load_dotenv
from ual.logging import get_logger

load_dotenv()

logging = get_logger("lubw_client.utils")

MEZ = timezone(timedelta(hours=1))  # feste Zeitachse der JSON-Ausgabe, ohne Sommerzeit


def get_timestamps_with_offset(offset_hours: int = 2) -> tuple[str, str, int, int]:
    """
    Liefert (date_from, date_to, time_from, time_to) für die letzte vollständige
    Stunde auf der MEZ-Zeitachse der API.

    Eine Stunde wird über ihr Ende adressiert: time_from = time_to = n bedeutet
    (n-1):00 bis n:00, n = 24 bedeutet 23:00 bis 24:00.
    """
    now = datetime.now(MEZ).replace(minute=0, second=0, microsecond=0)
    hour_end = now - timedelta(hours=offset_hours)

    day, hour = hour_end.date(), hour_end.hour
    if hour == 0:  # Mitternacht gehört zum Vortag, als Stunde 24
        day, hour = day - timedelta(days=1), 24

    date_str = day.strftime("%Y-%m-%d")
    return date_str, date_str, hour, hour


def get_config(file: str) -> dict:
    os_independent_path = _get_caller_directory(2) / Path(file)
    try:
        with open(os_independent_path, "r") as f:
            return yaml.safe_load(f)
    except FileNotFoundError:
        logging.error("No config found in directory")
        raise
    except OSError:
        logging.error("IOError: An I/O error occurred")
        raise
    except Exception as e:
        logging.error(f"An unexpected error occurred: {e}")
        raise


def _get_caller_directory(stack_position: int) -> Path:
    caller_file = inspect.stack()[stack_position].filename
    return Path(caller_file).parent


def fetch_station_data(
    station: str,
    components: dict,
    date_from: str,
    date_to: str,
    time_from: int,
    time_to: int,
) -> pd.DataFrame | None:
    if (date_to, time_to) < (date_from, time_from):
        raise ValueError(
            f"End of range must not be before start: {date_from}/{time_from}"
        )

    station_data: dict = {}
    session = requests.Session()

    # --- 1. Messwerte, ein Request pro Stoff -------------------------------
    for name, cfg in components.items():
        params = {
            "station": station,
            "component": cfg["component"],
            "scope": cfg["scope"],
            "date_from": date_from,
            "date_to": date_to,
            "time_from": time_from,
            "time_to": time_to,
        }
        try:
            data = get_lubw_data(session, "measures/json", params)
        except requests.exceptions.RequestException as e:
            logging.info(
                f"Error fetching {name} (component {cfg['component']}) "
                f"at {station}: {e}"
            )
            continue
        extract_data(station_data, name, data)

    # --- 2. LQI, ein Request pro Station (liefert alle Stoffe) -------------
    lqi_params = {
        "station": station,
        "date_from": date_from,
        "date_to": date_to,
        "time_from": time_from,
        "time_to": time_to,
    }
    try:
        extract_lqi_data(
            station_data,
            components,
            get_lubw_data(session, "airquality/json", lqi_params),
        )
    except requests.exceptions.RequestException as e:
        logging.info(f"Error fetching LQI at {station}: {e}")

    if not station_data:
        return None
    station_dataframe = pd.DataFrame(list(station_data.values()))
    station_dataframe["datetime"] = pd.to_datetime(station_dataframe["datetime"])
    return station_dataframe.sort_values("datetime").reset_index(drop=True)


def _parse_end(value: str) -> str:
    """'2026-11-28 24:00:00' -> '2026-11-29 00:00:00'; pandas kennt keine Stunde 24."""
    day, time = value.split(" ", 1)
    if time.startswith("24:"):
        next_day = datetime.strptime(day, "%Y-%m-%d").astimezone() + timedelta(days=1)
        return f"{next_day:%Y-%m-%d} 00:00:00"
    return value


def extract_data(station_data: dict, component: str, data: dict) -> None:
    """Sammelt einen Stoff in das breite Dict ein, Schluessel ist 'date end'."""
    hours_by_station = data.get("data") or {}
    if not hours_by_station:          # gueltige Abfrage, aber keine Messwerte
        return

    columns = data["indices"]["data"]["station id"]["date start"]
    i_value = columns.index("value")
    i_end = columns.index("date end")

    for hours in hours_by_station.values():
        for row in hours.values():
            value = row[i_value]
            if value is None:          # z. B. 25.10.2026, 01:00
                continue
            end = _parse_end(row[i_end])
            station_data.setdefault(end, {"datetime": end})[component] = float(value)


def get_lubw_data(session: requests.Session, endpoint: str, params: dict) -> dict:
    base_url = os.getenv("LUBW_BASE_URL")
    if not base_url:
        raise RuntimeError("LUBW_BASE_URL is not set")
    response = session.get(url=f"{base_url}/{endpoint}", params=params)
    response.raise_for_status()
    response.encoding = "utf-8"
    return response.json()


def convert_values(station_data: pd.DataFrame) -> pd.DataFrame:
    # Achtung: "unixtime" ist Absicht/Tippfehler aus der Altversion. Die Spalte
    # heisst "unix_time", wird hier also zu float. Das ist erwuenscht, weil
    # numpy.int64 nicht JSON-serialisierbar ist. In Influx ist unix_time
    # ohnehin nur der Zeitstempel (json_time_key), kein Feld.
    for col in station_data.columns:
        if col not in ["datetime", "datetime_utc", "unixtime"]:
            station_data[col] = station_data[col].astype(float)
    return station_data


def convert_timestamps(station_dataframe: pd.DataFrame) -> pd.DataFrame:
    station_dataframe["datetime"] = (
        pd.to_datetime(station_dataframe["datetime"]).dt.tz_localize(MEZ)
    )
    utc = station_dataframe["datetime"].dt.tz_convert("UTC")
    station_dataframe["datetime_utc"] = utc.dt.strftime("%Y-%m-%dT%H:%M:%S")
    # Nicht astype("int64") // 10**9: pandas 3 speichert standardmaessig in
    # Mikrosekunden, der Faktor waere dann 1000x zu klein. Subtraktion vom
    # Epoch und Division durch Timedelta ist aufloesungsunabhaengig.
    station_dataframe["unix_time"] = (
        (utc - pd.Timestamp("1970-01-01", tz="UTC")) // pd.Timedelta(seconds=1)
    ).astype("int64")
    return station_dataframe


def _airquality_layout(data: dict) -> tuple[int, int, int, list[str]]:
    """Liest die Spaltenpositionen aus dem indices-Block der airquality-Antwort."""
    idx = data["indices"]["data"]["station id"]
    top = idx["date start (CET)"]     # ["date end (CET)"]
    fields = idx["date start"]        # {"1": "total index", "2": ..., "3": [...]}

    i_end = top.index("date end (CET)")
    i_total = next(int(k) for k, v in fields.items() if v == "total index")
    i_comp, sub = next(
        (int(k), v) for k, v in fields.items() if isinstance(v, list)
    )
    return i_end, i_total, i_comp, sub


def extract_lqi_data(station_data: dict, components: dict, data: dict) -> None:
    """Mischt den LQI in die bereits gesammelten Messwerte (gleicher date-end-Key)."""
    hours_by_station = data.get("data") or {}
    if not hours_by_station:          # gueltige Abfrage, aber keine Daten
        return

    i_end, i_total, i_comp, sub = _airquality_layout(data)
    i_cid = sub.index("component id")
    i_index = sub.index("index")

    # component id -> YAML-Name, z. B. {1: "PM10", 9: "PM2.5", 3: "O3", 5: "NO2"}
    by_component = {cfg["component"]: name for name, cfg in components.items()}

    for hours in hours_by_station.values():
        for row in hours.values():
            end = _parse_end(row[i_end])
            entry = station_data.setdefault(end, {"datetime": end})
            entry["lqi"] = float(row[i_total])
            for part in row[i_comp:]:
                if not isinstance(part, list):
                    continue
                name = by_component.get(part[i_cid])
                if name is None:      # Stoff, den diese Station nicht liefert
                    continue
                entry[f"{name}_lqi"] = float(part[i_index])

def to_publishable_records(station_dataframe: pd.DataFrame) -> list[dict]:
    station_dataframe = station_dataframe.copy()
    for column in ("datetime", "datetime_utc"):
        if column in station_dataframe:
            station_dataframe[column] = station_dataframe[column].astype(str)
    return [
        {key: value for key, value in row.items() if pd.notna(value)}
        for row in station_dataframe.to_dict(orient="records")
    ]