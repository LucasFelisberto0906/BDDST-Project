from dash import Dash, dcc, html, Input, Output
import plotly.graph_objects as go
import requests

app = Dash(__name__)

API_URL = "http://127.0.0.1:8000"

app.layout = html.Div([
    html.H1("Big Data Weather Dashboard"),

    # Live weather received through WebSocket
    html.H2("Live Weather"),
    html.Div("Connecting to weather service...", id="websocket-status"),
    html.Div(id="weather-data"),

    # Store for WebSocket messages
    dcc.Store(id="weather-store"),

    # AI predictions
    html.H2("AI Predictions"),
    html.Div(id="prediction-data"),

    # Historical graph
    html.H2("Historical Temperature"),
    dcc.Graph(id="historical-graph"),

    # Refresh REST data every 5 seconds
    dcc.Interval(
        id="refresh",
        interval=5000,
        n_intervals=0
    )
])


# Update live weather whenever a WebSocket message arrives
@app.callback(
    Output("weather-data", "children"),
    Output("websocket-status", "children"),
    Input("weather-store", "data")
)
def update_live_weather(weather):

    if not weather:
        return "Waiting for weather data...", "Connecting to WebSocket..."

    # Handle a possible string payload
    if isinstance(weather, str):
        import json
        try:
            weather = json.loads(weather)
        except json.JSONDecodeError:
            return f"Received: {weather}", "Connected"

    if not isinstance(weather, dict):
        return f"Received: {weather}", "Connected"

    weather_display = html.Div([
        html.P(f"Temperature: {weather.get('temperature', 'N/A')} °C"),
        html.P(f"Humidity: {weather.get('humidity', 'N/A')} %"),
        html.P(f"Wind speed: {weather.get('wind_speed', 'N/A')} m/s")
    ])

    return weather_display, "WebSocket connected"


# Update predictions and historical data using REST
@app.callback(
    Output("prediction-data", "children"),
    Output("historical-graph", "figure"),
    Input("refresh", "n_intervals")
)
def update_rest_data(n):

    # Default empty figure in case the API is unavailable
    figure = go.Figure()

    try:
        prediction_response = requests.get(
            f"{API_URL}/predictions",
            timeout=5
        )
        prediction_response.raise_for_status()
        prediction = prediction_response.json()

        prediction_display = html.Div([
            html.P(
                f"Predicted temperature: "
                f"{prediction.get('predicted_temperature', 'N/A')} °C"
            ),
            html.P(
                f"Confidence: "
                f"{prediction.get('confidence', 0) * 100:.1f}%"
            )
        ])

    except requests.RequestException as e:
        prediction_display = html.P(f"Prediction API error: {e}")

    try:
        historical_response = requests.get(
            f"{API_URL}/historical",
            timeout=5
        )
        historical_response.raise_for_status()
        historical = historical_response.json()

        records = historical.get("records", [])

        temperatures = [
            record["temperature"]
            for record in records
            if "temperature" in record
        ]

        figure.add_trace(go.Scatter(
            x=list(range(len(temperatures))),
            y=temperatures,
            mode="lines+markers",
            name="Temperature"
        ))

        figure.update_layout(
            title="Historical Temperature",
            xaxis_title="Measurement",
            yaxis_title="Temperature (°C)"
        )

    except requests.RequestException:
        figure.update_layout(
            title="Could not load historical data"
        )

    return prediction_display, figure


if __name__ == "__main__":
    app.run(debug=True, port=8050)
