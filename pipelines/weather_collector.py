from requests import get
from typing import List, Dict, Any
from datetime import datetime
import logging
import dateutil.parser

logger = logging.getLogger(__name__)

class WeatherCollector:
    def __init__(self, towns: List[Dict[str, Any]]):
        self.towns = towns

    def collect_weather_data(self) -> List[Dict[str, Any]]:
        logger.info('Fetching data')
        town_data = []
        for town in self.towns:
            lat_str = town['lat'].replace('−', '-')
            lon_str = town['long'].replace('−', '-')
            url = (f"https://air-quality-api.open-meteo.com/v1/air-quality?"
                   f"latitude={float(lat_str)}&longitude={float(lon_str)}"
                   f"&hourly=pm2_5,pm10,ozone,carbon_monoxide,nitrogen_dioxide,"
                   f"sulphur_dioxide,uv_index")
            resp = get(url)
            resp.raise_for_status()
            data = resp.json()
            data['town'] = town['name']
            town_data.append(data)
        return town_data

    def sanitize_measurements(self, data: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        logger.info('Cleaning up phase')
        clean = []
        for town in data:
            new_data = {
                "town": town["town"].capitalize(),
                "longitude": town["longitude"],
                "latitude": town["latitude"],
                "timezone": town.get("timezone"),
                "elevation": town.get("elevation"),
                "time": town["hourly"]["time"],
                "pm2_5": town["hourly"].get("pm2_5", []),
                "pm10": town["hourly"].get("pm10", []),
                "ozone": town["hourly"].get("ozone", []),
                "carbon_monoxide": town["hourly"].get("carbon_monoxide", []),
                "nitrogen_dioxide": town["hourly"].get("nitrogen_dioxide", []),
                "sulphur_dioxide": town["hourly"].get("sulphur_dioxide", []),
                "uv_index": town["hourly"].get("uv_index", [])
            }
            clean.append(new_data)
        return clean

    def structure_readings(self, data: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        logger.info('Data alignment')
        pollutants = ["pm2_5", "pm10", "ozone", "carbon_monoxide", "nitrogen_dioxide", "sulphur_dioxide", "uv_index"]
        final_aligned = []

        for town in data:
            measurements = []
            times = town.get("time", [])
            for i, timestamp in enumerate(times):
                try:
                    dt = dateutil.parser.isoparse(timestamp)
                except Exception:
                    dt = datetime.fromisoformat(timestamp)
                record = {"time": dt}
                for p in pollutants:
                    arr = town.get(p, [])
                    record[p] = arr[i] if i < len(arr) else None
                measurements.append(record)

            aligned = {
                "town": town.get("town"),
                "longitude": town.get("longitude"),
                "latitude": town.get("latitude"),
                "timezone": town.get("timezone"),
                "elevation": town.get("elevation"),
                "measurements": measurements
            }
            final_aligned.append(aligned)

        return final_aligned
