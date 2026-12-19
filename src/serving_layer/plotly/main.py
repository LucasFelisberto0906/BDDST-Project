import json
import threading

import requests
import websocket

from dash import Dash, dcc, html, Input, Output
import plotly.graph_objects as go


class WeatherDashboard:

    def __init__(self):
        self.api_url = "http://127.0.0.1:8000"
        self.websocket_url = "ws://127.0.0.1:8000/ws/weather"

        self.app = Dash(__name__)

        # Store the latest weather received from WebSocket
        self.latest_weather = None
        self.weather_lock = threading.Lock()

        # WebSocket thread control
        self.stop_event = threading.Event()
        self.websocket_thread = None

        self.setup_layout()
        self.setup_callbacks()

    # --------------------------------------------------
    # DASH LAYOUT
    # --------------------------------------------------

    def setup_layout(self):

        self.app.layout = html.Div([

            html.H1("Big Data Weather Dashboard"),

            # Live weather
            html.H2("Live Weather"),
            html.Div(
                id="weather-data",
                children="Waiting for weather data..."
            ),

            # AI predictions
            html.H2("AI Predictions"),
            html.Div(id="prediction-data"),

            # Historical graph
            html.H2("Historical Temperature"),
            dcc.Graph(id="historical-graph"),

            # Update live weather every second
            dcc.Interval(
                id="weather-refresh",
                interval=1000,
                n_intervals=0
            ),

            # Update predictions and history every 5 seconds
            dcc.Interval(
                id="data-refresh",
                interval=5000,
                n_intervals=0
            )

        ])

    # --------------------------------------------------
    # WEBSOCKET CLIENT
    # --------------------------------------------------

    def on_message(self, ws, message):

        try:
            weather = json.loads(message)

            if isinstance(weather, dict):
                with self.weather_lock:
                    self.latest_weather = weather

                print("Received weather:", weather)
            else:
                print("Unexpected weather format:", weather)

        except json.JSONDecodeError:
            print("Invalid JSON received:", message)

    def on_error(self, ws, error):
        print("WebSocket error:", error)

    def on_close(self, ws, close_status_code, close_msg):
        print("WebSocket connection closed")

    def on_open(self, ws):
        print("Connected to weather WebSocket")

    def websocket_worker(self):

        while not self.stop_event.is_set():

            try:
                ws = websocket.WebSocketApp(
                    self.websocket_url,
                    on_open=self.on_open,
                    on_message=self.on_message,
                    on_error=self.on_error,
                    on_close=self.on_close
                )

                # Automatically reconnect after connection loss
                ws.run_forever(
                    ping_interval=20,
                    ping_timeout=10
                )

            except Exception as error:
                print("WebSocket connection failed:", error)

            if not self.stop_event.is_set():
                print("Reconnecting to WebSocket in 5 seconds...")
                self.stop_event.wait(5)

    def start_websocket(self):

        self.websocket_thread = threading.Thread(
            target=self.websocket_worker,
            daemon=True
        )

        self.websocket_thread.start()

    # --------------------------------------------------
    # REST API
    # --------------------------------------------------

    def get_predictions(self):

        try:
            response = requests.get(
                f"{self.api_url}/predictions",
                timeout=5
            )

            response.raise_for_status()
            return response.json()

        except requests.RequestException as error:
            print("Prediction API error:", error)
            return None

    def get_historical(self):

        try:
            response = requests.get(
                f"{self.api_url}/historical",
                timeout=5
            )

            response.raise_for_status()
            return response.json()

        except requests.RequestException as error:
            print("Historical API error:", error)
            return None

    # --------------------------------------------------
    # DASH CALLBACKS
    # --------------------------------------------------

    def setup_callbacks(self):

        # Update live weather using WebSocket data
        @self.app.callback(
            Output("weather-data", "children"),
            Input("weather-refresh", "n_intervals")
        )
        def update_weather(n):

            with self.weather_lock:
                weather = self.latest_weather

            if weather is None:
                return "Waiting for weather data..."

            return html.Div([

                html.P(
                    f"Temperature: {weather.get('temperature', 'N/A')} °C"
                ),

                html.P(
                    f"Humidity: {weather.get('humidity', 'N/A')} %"
                ),

                html.P(
                    f"Wind speed: {weather.get('wind_speed', 'N/A')} m/s"
                )

            ])

        # Update predictions and historical graph using REST
        @self.app.callback(
            Output("prediction-data", "children"),
            Output("historical-graph", "figure"),
            Input("data-refresh", "n_intervals")
        )
        def update_dashboard(n):

            # Get AI predictions
            prediction = self.get_predictions()

            if prediction:
                prediction_display = html.Div([

                    html.P(
                        "Predicted temperature: "
                        f"{prediction.get('predicted_temperature', 'N/A')} °C"
                    ),

                    html.P(
                        "Confidence: "
                        f"{prediction.get('confidence', 0) * 100:.1f}%"
                    )

                ])
            else:
                prediction_display = "Prediction data unavailable"

            # Get historical data
            historical = self.get_historical()

            figure = go.Figure()

            if historical:

                records = historical.get("records", [])

                temperatures = [
                    record["temperature"]
                    for record in records
                    if isinstance(record, dict)
                    and "temperature" in record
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

            return prediction_display, figure

    # --------------------------------------------------
    # START DASHBOARD
    # --------------------------------------------------

    def run(self):

        self.start_websocket()

        try:
            self.app.run(
                debug=True,
                port=8050,
                use_reloader=False
            )

        finally:
            self.stop_event.set()

            if self.websocket_thread:
                self.websocket_thread.join(timeout=3)


# ------------------------------------------------------
# MAIN
# ------------------------------------------------------

if __name__ == "__main__":

    dashboard = WeatherDashboard()
    dashboard.run()
