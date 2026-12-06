import requests
import pandas as pd

url = "https://opendataapi.dmi.dk/v2/metObs/collections/observation/items"

params = {
    "parameterId": "wind_speed_past1h",
    "limit": 10
}

response = requests.get(url, params=params, timeout=30)

print("Status:", response.status_code)
print("URL:", response.url)
print("Response:", response.text[:2000])

response.raise_for_status()

data = response.json()
print("Number of observations:", len(data.get("features", [])))