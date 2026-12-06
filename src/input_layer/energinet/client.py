"""
The main purpose of this file is to fetch data from Energinet Data Base, only that
"""


import requests
import pandas as pd
import json

BASE_URL = "https://api.energidataservice.dk/dataset"


def fetch_production_consumption(
        start: str,
        end: str,
        price_area: str,
        limit: int = 100
) -> pd.DataFrame: \

    url = f"{BASE_URL}/ProductionConsumptionSettlement"

    if isinstance(price_area, str):
        price_area = [price_area]
    
    params = {
        "start": start,
        "end": end,
        "filter": json.dumps({"PriceArea": price_area}),
        "limit": limit
    }

    response = requests.get(url=url, params=params)

    # Raise an error if the API request failed
    response.raise_for_status()

    data = response.json()


    return pd.DataFrame(data["records"])


def fetch_day_ahead_prices(
        start: str, 
        end: str,
        price_area: str,
        limit: int = 100
) -> pd.DataFrame:
    
    url = f"{BASE_URL}/DayAheadPrices"
    
    params = {
        "start": start,
        "end": end,
        "filter": json.dumps({"PriceArea": price_area}),
        "limit": limit,
    }

    response = requests.get(url=url, params=params)

    # Raise an error if the API request failed
    response.raise_for_status()

    data = response.json()


    return pd.DataFrame(data["records"])
    