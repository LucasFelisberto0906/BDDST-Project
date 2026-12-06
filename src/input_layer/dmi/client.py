"""
The main purpose of this file is to fetch data from DMI Data Base, only that
"""

import requests
import pandas as pd
import json

BASE_URL = "https://opendataapi.dmi.dk/v2/metObs"

def fetch_observations(
        start: str,
        end: str,
        parameter_id: str,
        station_id: str,
        limit: int = 100
) -> pd.DataFrame: 
    """
    Fetch meteorological observations from the DMI API for a specific
    parameter, station, and time period.

    Parameters
    ----------
    start : str
        Start date or timestamp of the requested period.
    end : str
        End date or timestamp of the requested period.
    parameter_id : str
        DMI identifier of the meteorological parameter to retrieve,
        such as wind speed or temperature.
    station_id : str
        Identifier of the DMI meteorological station.
    limit : int, optional
        Maximum number of observations to retrieve. Default is 100.

    Returns
    -------
    pd.DataFrame
        DataFrame containing the requested meteorological observations.
    """
     
    url = f"{BASE_URL}/collections/observation/items"

    params = {
        "datetime": f"{start}/{end}",
        "parameterId": parameter_id,
        "stationId": station_id,
        "limit": limit
    }


    response = requests.get(url=url, params=params)

    # Raise an error if the API request failed
    response.raise_for_status()

    data = response.json()
    print(json.dumps(data, indent=4))

    return pd.DataFrame(data["features"])


def fetch_stations(
        limit: int = 100
) -> pd.DataFrame:
    """
    Fetch meteorological stations from the DMI API.

    Parameters
    ----------
    limit : int, optional
        Maximum number of stations to retrieve. Default is 1000.

    Returns
    -------
    pd.DataFrame
        DataFrame containing the available DMI meteorological stations.
    """
    url = f"{BASE_URL}/collections/station/items"

    params = {
        "limit": limit
    }

    response = requests.get(url=url, params=params)
    response.raise_for_status()

    data = response.json()

    return pd.json_normalize(data["features"])



# met_df = fetch_observations(
#     start="2026-08-01T00:00:00Z",
#     end="2026-08-08T00:00:00Z",
#     parameter_id="wind_speed_past1h",
#     station_id="05408",
#     limit=100
# )