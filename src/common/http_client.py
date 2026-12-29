import os
import tomllib
from pathlib import Path
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


DEFAULT = (
    Path(__file__).resolve().parents[2]
    / "config"
    / "ingestion.toml"
)

with Path(os.getenv("INGESTION_CONFIG", DEFAULT)).open("rb") as file:
    SETTINGS = tomllib.load(file)

HTTP = SETTINGS["http"]

session = requests.Session()

retry = Retry(
    total=HTTP["retries"],
    backoff_factor=HTTP["backoff_factor"],
    status_forcelist=[429, 500, 502, 503, 504],
    allowed_methods=["GET"],
    respect_retry_after_header=True,
)

session.mount(
    "https://",
    HTTPAdapter(max_retries=retry)
)


def get_json(url, params=None):
    response = session.get(
        url,
        params=params,
        timeout=HTTP["timeout_seconds"],
    )

    response.raise_for_status()

    return response.json()