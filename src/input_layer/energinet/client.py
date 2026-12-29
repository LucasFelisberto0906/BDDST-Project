"""
The main purpose of this file is to fetch data from Energinet Data Base, only that
"""


from src.common.http_client import SETTINGS, get_json
import pandas as pd
import json

CONFIG = SETTINGS["energinet"]
BASE_URL = CONFIG["url"]
TIME_FIELDS = {
    CONFIG["prices"]: "TimeUTC",
    CONFIG["settlement"]: "HourUTC",
    CONFIG["realtime"]: "Minutes5UTC",
}

def iter_records(
    dataset,
    start,
    end,
    price_area,
    *,
    page_size=1000,
    limit=None,
    start_offset=None,
    end_offset=None
):
    """Page through one time range. limit caps the total number of rows."""
    areas = [price_area] if isinstance(price_area, str) else list(price_area)

    if not areas or page_size <= 0 or (limit is not None and limit < 0):
        raise ValueError("Check price areas, page size and limit")

    offset = 0
    previous = None

    while limit is None or offset < limit:
        size = page_size if limit is None else min(page_size, limit - offset)

        params = {
            "start": start,
            "end": end,
            "filter": json.dumps({"PriceArea": areas}),
            "sort": f"{TIME_FIELDS[dataset]} ASC,PriceArea ASC",
            "limit": size,
            "offset": offset,
        }

        if start_offset is not None:
            params["startOffset"] = start_offset

        if end_offset is not None:
            params["endOffset"] = end_offset

        page = get_json(f"{BASE_URL}/{dataset}", params)["records"]

        if not page:
            break

        if page == previous:
            raise ValueError("Energinet returned the same page twice")

        yield from page[:size]

        offset += min(size, len(page))

        if len(page) < size:
            break

        previous = page



def fetch_production_consumption(
    start: str,
    end: str,
    price_area: str,
    limit: int = 100
) -> pd.DataFrame:
    return pd.DataFrame(
        iter_records(CONFIG["settlement"], start, end, price_area, limit=limit)
    )


def fetch_day_ahead_prices(
    start: str,
    end: str,
    price_area: str,
    limit: int = 100
) -> pd.DataFrame:
    return pd.DataFrame(
        iter_records(CONFIG["prices"], start, end, price_area, limit=limit)
    )

def fetch_realtime_production(
    start: str,
    end: str,
    price_area: str,
    limit: int = 100
) -> pd.DataFrame:
    """Power readings in MW, distinct from settlement energy in MWh."""
    return pd.DataFrame(
        iter_records(CONFIG["realtime"], start, end, price_area, limit=limit)
    )
