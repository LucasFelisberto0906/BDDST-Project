import json
import threading
from datetime import datetime, timedelta
import requests
import websocket
from dash import Dash, dcc, html, Input, Output, State, ctx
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

            # Historical temperature graph
            html.H2("Historical Temperature"),
            dcc.Graph(id="historical-graph"),

            # Electricity prices
            html.H2("Electricity Prices"),

            # Selected electricity date range
            dcc.Store(
                id="electricity-range",
                data=7
            ),

            # Electricity range buttons
            html.Div([

                html.Button(
                    f"{days} Day{'s' if days > 1 else ''}",
                    id=f"electricity-{days}-day",
                    n_clicks=0,
                    style={
                        "margin": "5px",
                        "padding": "10px 20px",
                        "cursor": "pointer"
                    }
                )

                for days in range(1, 8)

            ]),

            # Electricity graph
            dcc.Graph(id="electricity-graph"),

            # Update live weather every second
            dcc.Interval(
                id="weather-refresh",
                interval=1000,
                n_intervals=0
            ),

            # Update predictions and graphs every 5 seconds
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

    def get_electricity(self, days=7):

        try:
            # End of the currently imported dataset
            end_date = datetime(2026, 8, 8, 0, 0)

            start_date = end_date - timedelta(days=days)

            response = requests.get(
                f"{self.api_url}/electricity",
                params={
                    "from": start_date.isoformat(),
                    "to": end_date.isoformat(),
                    "area": "DK1"
                },
                timeout=10
            )

            response.raise_for_status()
            return response.json()

        except requests.RequestException as error:
            print("Electricity API error:", error)
            return None

    # --------------------------------------------------
    # DASH CALLBACKS
    # --------------------------------------------------

    def setup_callbacks(self):

        # ----------------------------------------------
        # UPDATE LIVE WEATHER
        # ----------------------------------------------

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

        # ----------------------------------------------
        # UPDATE ELECTRICITY DATE RANGE
        # ----------------------------------------------

        @self.app.callback(
            Output("electricity-range", "data"),

            *[
                Input(f"electricity-{days}-day", "n_clicks")
                for days in range(1, 8)
            ],

            prevent_initial_call=True
        )
        def select_electricity_range(*args):

            button = ctx.triggered_id

            if button:
                days = int(button.split("-")[1])
                print(f"Electricity range selected: {days} days")
                return days

            return 7

        # ----------------------------------------------
        # UPDATE PREDICTIONS AND TEMPERATURE GRAPH
        # ----------------------------------------------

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

            temperature_figure = go.Figure()

            if historical:

                records = historical.get("records", [])

                temperatures = [
                    record["temperature"]
                    for record in records
                    if isinstance(record, dict)
                    and "temperature" in record
                ]

                temperature_figure.add_trace(go.Scatter(
                    x=list(range(len(temperatures))),
                    y=temperatures,
                    mode="lines+markers",
                    name="Temperature"
                ))

            temperature_figure.update_layout(
                title="Historical Temperature",
                xaxis_title="Measurement",
                yaxis_title="Temperature (°C)"
            )

            return prediction_display, temperature_figure

        # ----------------------------------------------
        # UPDATE ELECTRICITY GRAPH
        # ----------------------------------------------

        @self.app.callback(
            Output("electricity-graph", "figure"),

            Input("electricity-range", "data"),
            Input("data-refresh", "n_intervals")
        )
        def update_electricity_graph(days, n):

            if days is None:
                days = 7

            electricity = self.get_electricity(days)

            figure = go.Figure()

            if electricity:

                records = electricity.get("records", [])

                timestamps = [
                    record["timestamp"]
                    for record in records
                    if record.get("timestamp") is not None
                ]

                prices = [
                    record["price_dkk"]
                    for record in records
                    if record.get("timestamp") is not None
                ]

                figure.add_trace(go.Bar(
                    x=timestamps,
                    y=prices,
                    name="Day-Ahead Price",
                    hovertemplate=(
                        "Time: %{x}<br>"
                        "Price: %{y:.2f} DKK/MWh"
                        "<extra></extra>"
                    )
                ))

            figure.update_layout(
                title=f"Electricity Day-Ahead Prices (DK1) - {days} Days",
                xaxis_title="Timestamp",
                yaxis_title="Price (DKK/MWh)",
                xaxis=dict(
                    tickangle=-45
                )
            )

            return figure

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
