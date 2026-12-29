"""
The main purpose of this file is to fetch data from DMI Data Base, only that
"""
from urllib.parse import urljoin, urlsplit
import pandas as pd
from src.common.http_client import SETTINGS, get_json

CONFIG = SETTINGS["dmi"]
BASE_URL = CONFIG["url"]

def iter_features(collection, filters, *, page_size=1000, limit=None):
    if page_size <= 0 or (limit is not None and limit < 0):
        raise ValueError("Check page size and limit")
    url = f"{BASE_URL}/collections/{collection}/items"
    params = {**filters, "limit": min(page_size, limit) if limit else page_size}
    seen = set()
    count = 0
    while url and (limit is None or count < limit):
        if url in seen or urlsplit(url)[:2] != urlsplit(BASE_URL)[:2]:
            raise ValueError("Repeated or unexpected DMI pagination URL")
        seen.add(url)
        data = get_json(url, params)
        for feature in data["features"]:
            yield feature
            count += 1
            if count == limit:
                return
        href = next(
            (x["href"] for x in data.get("links", []) if x.get("rel") == "next"), None
        )
        url = urljoin(url, href) if href else None
        params = None


def iter_observations(
    start: str,
    end: str,
    parameter_id: str,
    station_id: str,
    **options
):
    return iter_features(
        "observation",
        {
            "datetime": f"{start}/{end}",
            "parameterId": parameter_id,
            "stationId": station_id,
        },
        **options,
    )


def fetch_observations(
        start: str,
        end: str,
        parameter_id: str,
        station_id: str,
        limit: int = 100
) -> pd.DataFrame: 
    return pd.DataFrame(
        iter_observations(start, end, parameter_id, station_id, limit=limit)
    )


def fetch_stations(
        limit: int = 100
) -> pd.DataFrame:
    return pd.json_normalize(list(iter_features("station", {}, limit=limit)))