import json
import threading
from datetime import datetime, timedelta

import requests
import websocket

from dash import Dash, dcc, html, Input, Output, ctx
import plotly.graph_objects as go
from plotly.subplots import make_subplots


class WeatherDashboard:

    def __init__(self):

        self.api_url = "http://127.0.0.1:8000"
        self.websocket_url = "ws://127.0.0.1:8000/ws/weather"

        self.app = Dash(__name__)

        self.latest_weather = None
        self.weather_lock = threading.Lock()

        self.stop_event = threading.Event()
        self.websocket_thread = None

        self.setup_layout()
        self.setup_callbacks()

    # --------------------------------------------------
    # DATA HELPERS
    # --------------------------------------------------

    def get_records(self, data):

        if isinstance(data, list):
            records = data

        elif isinstance(data, dict):
            records = data.get("records", [])

        else:
            return []

        if not isinstance(records, list):
            return []

        records = [
            record for record in records
            if isinstance(record, dict)
            and record.get("timestamp") is not None
        ]

        return sorted(
            records,
            key=lambda record: record["timestamp"]
        )

    def get_number(self, record, field):

        value = record.get(field)

        if value is None:
            return None

        try:
            return float(value)
        except (ValueError, TypeError):
            return None

    # --------------------------------------------------
    # DASH LAYOUT
    # --------------------------------------------------

    def setup_layout(self):

        self.app.layout = html.Div([

            html.H1("Big Data Weather Dashboard"),

            html.H2("Electricity Area"),

            dcc.Store(
                id="selected-area",
                data="DK1"
            ),

            html.Button(
                "DK1",
                id="area-dk1",
                n_clicks=0,
                style={
                    "margin": "5px",
                    "padding": "10px 20px",
                    "cursor": "pointer"
                }
            ),

            html.Button(
                "DK2",
                id="area-dk2",
                n_clicks=0,
                style={
                    "margin": "5px",
                    "padding": "10px 20px",
                    "cursor": "pointer"
                }
            ),

            html.H2("Live Weather"),

            html.Div(
                id="weather-data",
                children="Waiting for weather data..."
            ),

            html.H2("AI Predictions"),

            html.Div(id="prediction-data"),

            html.H2("Electricity Prices"),

            dcc.Store(
                id="electricity-range",
                data=7
            ),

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

            dcc.Graph(id="electricity-graph"),

            html.H2("Energy Production"),

            dcc.Graph(id="production-graph"),

            html.H2("Energy and Weather"),

            dcc.Graph(id="historical-graph"),

            dcc.Interval(
                id="weather-refresh",
                interval=1000,
                n_intervals=0
            ),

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

    def get_energy_weather(self, days=7, area="DK1"):

        try:

            end_date = datetime(2026, 8, 8, 0, 0)
            start_date = end_date - timedelta(days=days)

            print("Requesting:", start_date, "to", end_date)

            response = requests.get(
                f"{self.api_url}/energy-weather",
                params={
                    "from": start_date.isoformat(),
                    "to": end_date.isoformat(),
                    "area": area
                },
                timeout=10
            )

            response.raise_for_status()
            return response.json()

        except requests.RequestException as error:

            print("Energy/weather API error:", error)
            return None

    def get_electricity(self, days=7, area="DK1"):

        try:

            end_date = datetime(2026, 8, 8, 0, 0)
            start_date = end_date - timedelta(days=days)

            response = requests.get(
                f"{self.api_url}/electricity",
                params={
                    "from": start_date.isoformat(),
                    "to": end_date.isoformat(),
                    "area": area
                },
                timeout=10
            )

            response.raise_for_status()
            return response.json()

        except requests.RequestException as error:

            print("Electricity API error:", error)
            return None

    def get_production(self, days=7, area="DK1"):

        try:

            end_date = datetime(2026, 8, 8, 0, 0)
            start_date = end_date - timedelta(days=days)

            response = requests.get(
                f"{self.api_url}/production",
                params={
                    "from": start_date.isoformat(),
                    "to": end_date.isoformat(),
                    "area": area
                },
                timeout=10
            )

            response.raise_for_status()
            return response.json()

        except requests.RequestException as error:

            print("Production API error:", error)
            return None

    # --------------------------------------------------
    # DASH CALLBACKS
    # --------------------------------------------------

    def setup_callbacks(self):

        # ----------------------------------------------
        # LIVE WEATHER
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
        # SELECT ELECTRICITY AREA
        # ----------------------------------------------

        @self.app.callback(
            Output("selected-area", "data"),
            Input("area-dk1", "n_clicks"),
            Input("area-dk2", "n_clicks"),
            prevent_initial_call=True
        )
        def select_area(dk1_clicks, dk2_clicks):

            if ctx.triggered_id == "area-dk1":
                print("Selected electricity area: DK1")
                return "DK1"

            if ctx.triggered_id == "area-dk2":
                print("Selected electricity area: DK2")
                return "DK2"

            return "DK1"

        # ----------------------------------------------
        # SELECT DATE RANGE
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

                return days

            return 7

        # ----------------------------------------------
        # AI PREDICTIONS AND ENERGY/WEATHER
        # ----------------------------------------------

        @self.app.callback(
            Output("prediction-data", "children"),
            Output("historical-graph", "figure"),
            Input("data-refresh", "n_intervals"),
            Input("electricity-range", "data"),
            Input("selected-area", "data")
        )
        def update_dashboard(n, days, area):

            days = days or 7
            area = area or "DK1"

            # ------------------------------------------
            # AI PREDICTIONS
            # ------------------------------------------

            prediction = self.get_predictions()

            if isinstance(prediction, dict):

                confidence = prediction.get("confidence", 0)

                try:
                    confidence = float(confidence) * 100
                except (ValueError, TypeError):
                    confidence = 0

                prediction_display = html.Div([

                    html.P(
                        "Predicted temperature: "
                        f"{prediction.get('predicted_temperature', 'N/A')} °C"
                    ),

                    html.P(
                        f"Confidence: {confidence:.1f}%"
                    )

                ])

            else:

                prediction_display = "Prediction data unavailable"

            # ------------------------------------------
            # ENERGY AND WEATHER DATA
            # ------------------------------------------

            data = self.get_energy_weather(days, area)

            records = self.get_records(data)

            figure = make_subplots(
                specs=[[{"secondary_y": True}]]
            )

            if records:

                timestamps = [
                    record["timestamp"]
                    for record in records
                ]

                temperature = [
                    self.get_number(record, "temperature_c")
                    for record in records
                ]

                wind_speed = [
                    self.get_number(record, "wind_speed_ms")
                    for record in records
                ]

                wind_production = [
                    self.get_number(record, "wind_production_mwh")
                    for record in records
                ]

                solar_production = [
                    self.get_number(record, "solar_production_mwh")
                    for record in records
                ]

                # Weather - primary Y axis

                figure.add_trace(
                    go.Scatter(
                        x=timestamps,
                        y=temperature,
                        name="Temperature",
                        mode="lines",
                        connectgaps=False
                    ),
                    secondary_y=False
                )

                figure.add_trace(
                    go.Scatter(
                        x=timestamps,
                        y=wind_speed,
                        name="Wind Speed",
                        mode="lines",
                        connectgaps=False
                    ),
                    secondary_y=False
                )

                # Energy production - secondary Y axis

                figure.add_trace(
                    go.Scatter(
                        x=timestamps,
                        y=wind_production,
                        name="Wind Production",
                        mode="lines",
                        connectgaps=False
                    ),
                    secondary_y=True
                )

                figure.add_trace(
                    go.Scatter(
                        x=timestamps,
                        y=solar_production,
                        name="Solar Production",
                        mode="lines",
                        connectgaps=False
                    ),
                    secondary_y=True
                )

            else:

                print(
                    f"No energy/weather records received for {area}, "
                    f"date range: {days} days"
                )

            figure.update_layout(
                title=f"Energy and Weather ({area}) - {days} Days",
                xaxis_title="Timestamp",
                hovermode="x unified",
                legend=dict(
                    orientation="h",
                    yanchor="bottom",
                    y=1.02,
                    xanchor="left",
                    x=0
                ),
                xaxis=dict(tickangle=-45)
            )

            figure.update_yaxes(
                title_text="Weather",
                secondary_y=False
            )

            figure.update_yaxes(
                title_text="Energy Production (MWh)",
                secondary_y=True
            )

            return prediction_display, figure

        # ----------------------------------------------
        # ELECTRICITY GRAPH
        # ----------------------------------------------

        @self.app.callback(
            Output("electricity-graph", "figure"),
            Input("electricity-range", "data"),
            Input("data-refresh", "n_intervals"),
            Input("selected-area", "data")
        )
        def update_electricity_graph(days, n, area):

            days = days or 7
            area = area or "DK1"

            electricity = self.get_electricity(days, area)

            records = self.get_records(electricity)

            figure = go.Figure()

            if records:

                timestamps = [
                    record["timestamp"]
                    for record in records
                ]

                prices = [
                    self.get_number(record, "price_dkk")
                    for record in records
                ]

                figure.add_trace(
                    go.Scatter(
                        x=timestamps,
                        y=prices,
                        name="Day-Ahead Price",
                        mode="lines",
                        hovertemplate=(
                            "Time: %{x}<br>"
                            "Price: %{y:.2f} DKK/MWh"
                            "<extra></extra>"
                        )
                    )
                )

            figure.update_layout(
                title=f"Electricity Day-Ahead Prices ({area}) - {days} Days",
                xaxis_title="Timestamp",
                yaxis_title="Price (DKK/MWh)",
                xaxis=dict(tickangle=-45)
            )

            return figure

        # ----------------------------------------------
        # ENERGY PRODUCTION GRAPH
        # ----------------------------------------------

        @self.app.callback(
            Output("production-graph", "figure"),
            Input("electricity-range", "data"),
            Input("data-refresh", "n_intervals"),
            Input("selected-area", "data")
        )
        def update_production_graph(days, n, area):

            days = days or 7
            area = area or "DK1"

            production = self.get_production(days, area)

            records = self.get_records(production)

            figure = go.Figure()

            if records:

                timestamps = [
                    record["timestamp"]
                    for record in records
                ]

                # Wind production: offshore + onshore

                wind = [

                    sum(
                        self.get_number(record, column) or 0
                        for column in [
                            "offshore_wind_lt100mw_mwh",
                            "offshore_wind_ge100mw_mwh",
                            "onshore_wind_lt50kw_mwh",
                            "onshore_wind_ge50kw_mwh"
                        ]
                    )

                    for record in records
                ]

                # Solar production

                solar = [

                    sum(
                        self.get_number(record, column) or 0
                        for column in [
                            "solar_power_lt10kw_mwh",
                            "solar_power_ge10_lt40kw_mwh",
                            "solar_power_ge40kw_mwh",
                            "solar_power_self_consumption_mwh"
                        ]
                    )

                    for record in records
                ]

                # Central power production

                central = [
                    self.get_number(record, "central_power_mwh")
                    for record in records
                ]

                figure.add_trace(
                    go.Scatter(
                        x=timestamps,
                        y=wind,
                        name="Wind Production",
                        mode="lines"
                    )
                )

                figure.add_trace(
                    go.Scatter(
                        x=timestamps,
                        y=solar,
                        name="Solar Production",
                        mode="lines"
                    )
                )

                figure.add_trace(
                    go.Scatter(
                        x=timestamps,
                        y=central,
                        name="Central Power",
                        mode="lines"
                    )
                )

            figure.update_layout(
                title=f"Energy Production ({area}) - {days} Days",
                xaxis_title="Timestamp",
                yaxis_title="Production (MWh)",
                xaxis=dict(tickangle=-45),
                hovermode="x unified"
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
                host="127.0.0.1",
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
