import json
import threading
from datetime import datetime, timedelta, timezone

import requests
import websocket

from dash import Dash, dcc, html, Input, Output, ctx
import plotly.graph_objects as go
from plotly.subplots import make_subplots


class WeatherDashboard:

    def __init__(self):

        self.api_url = "http://127.0.0.1:8000"

        self.weather_websocket_url = "ws://127.0.0.1:8000/ws/weather"
        self.prediction_websocket_url = "ws://127.0.0.1:8000/ws/predictions"

        self.app = Dash(__name__)

        # Latest weather reading for each area
        self.latest_weather = {
            "DK1": None,
            "DK2": None
        }

        # Latest prediction for each area
        self.latest_predictions = {
            "DK1": None,
            "DK2": None
        }

        self.weather_lock = threading.Lock()
        self.prediction_lock = threading.Lock()

        self.stop_event = threading.Event()

        self.weather_thread = None
        self.prediction_thread = None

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

            html.Div(
                id="prediction-data",
                children="Waiting for prediction data..."
            ),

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

                for days in [1, 7, 30]

            ]),

            dcc.Graph(id="electricity-graph"),

            html.H2("Energy Production"),

            dcc.Graph(id="production-graph"),

            html.H2("Energy and Weather"),

            dcc.Graph(id="historical-graph"),

            dcc.Interval(
                id="live-refresh",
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
    # WEATHER WEBSOCKET
    # --------------------------------------------------

    def on_weather_message(self, ws, message):

        try:

            weather = json.loads(message)

            if not isinstance(weather, dict):
                return

            with self.weather_lock:

                for area in ["DK1", "DK2"]:

                    if area in weather:

                        self.latest_weather[area] = weather[area]

            print("Weather updated:", weather)

        except (json.JSONDecodeError, TypeError) as error:

            print("Invalid weather message:", error)

    def weather_websocket_worker(self):

        while not self.stop_event.is_set():

            try:

                ws = websocket.WebSocketApp(
                    self.weather_websocket_url,
                    on_message=self.on_weather_message,
                    on_error=lambda ws, error: print(
                        "Weather WebSocket error:", error
                    ),
                    on_open=lambda ws: print(
                        "Connected to weather WebSocket"
                    ),
                    on_close=lambda ws, code, msg: print(
                        "Weather WebSocket closed"
                    )
                )

                ws.run_forever(
                    ping_interval=20,
                    ping_timeout=10
                )

            except Exception as error:
                print("Weather WebSocket connection failed:", error)

            if not self.stop_event.is_set():
                print("Reconnecting to weather WebSocket in 5 seconds...")
                self.stop_event.wait(5)

    # --------------------------------------------------
    # PREDICTION WEBSOCKET
    # --------------------------------------------------

    def on_prediction_message(self, ws, message):

        try:

            predictions = json.loads(message)

            if isinstance(predictions, dict):

                with self.prediction_lock:

                    for area in ["DK1", "DK2"]:

                        if area in predictions:
                            self.latest_predictions[area] = predictions[area]

                print("Received prediction update:", predictions)

            else:
                print("Unexpected prediction format:", predictions)

        except json.JSONDecodeError:
            print("Invalid prediction JSON:", message)

    def prediction_websocket_worker(self):

        while not self.stop_event.is_set():

            try:

                ws = websocket.WebSocketApp(
                    self.prediction_websocket_url,
                    on_message=self.on_prediction_message,
                    on_error=lambda ws, error: print(
                        "Prediction WebSocket error:", error
                    ),
                    on_open=lambda ws: print(
                        "Connected to prediction WebSocket"
                    ),
                    on_close=lambda ws, code, msg: print(
                        "Prediction WebSocket closed"
                    )
                )

                ws.run_forever(
                    ping_interval=20,
                    ping_timeout=10
                )

            except Exception as error:
                print("Prediction WebSocket connection failed:", error)

            if not self.stop_event.is_set():
                print("Reconnecting to prediction WebSocket in 5 seconds...")
                self.stop_event.wait(5)

    # --------------------------------------------------
    # START WEBSOCKETS
    # --------------------------------------------------

    def start_websockets(self):

        self.weather_thread = threading.Thread(
            target=self.weather_websocket_worker,
            daemon=True
        )

        self.prediction_thread = threading.Thread(
            target=self.prediction_websocket_worker,
            daemon=True
        )

        self.weather_thread.start()
        self.prediction_thread.start()

    # --------------------------------------------------
    # REST API
    # --------------------------------------------------

    def get_energy_weather(self, days=7, area="DK1"):

        try:

            end_date = datetime.now(timezone.utc).replace(tzinfo=None)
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

            end_date = datetime.now(timezone.utc).replace(tzinfo=None)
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

            end_date = datetime.now(timezone.utc).replace(tzinfo=None)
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
        # LIVE WEATHER AND PREDICTIONS
        # ----------------------------------------------

        @self.app.callback(
            Output("weather-data", "children"),
            Output("prediction-data", "children"),
            Input("live-refresh", "n_intervals"),
            Input("selected-area", "data")
        )
        def update_live_data(n, area):

            area = area or "DK1"

            # Get latest weather for selected area

            with self.weather_lock:
                weather = self.latest_weather.get(area)

            # Get latest prediction for selected area

            with self.prediction_lock:
                prediction = self.latest_predictions.get(area)
                if prediction is not None:

                    target_hour = datetime.fromisoformat(
                        prediction["target_hour"].replace("Z", "+00:00")
                    )

                    if target_hour.tzinfo is None:
                        target_hour = target_hour.replace(
                            tzinfo=timezone.utc
                        )

                    if target_hour <= datetime.now(timezone.utc):
                        prediction = None

            # ------------------------------------------
            # WEATHER DISPLAY
            # ------------------------------------------

            if weather is None:

                weather_display = "Waiting for weather data..."

            else:

                # Calculate the age of the weather observation
                observed_at = datetime.fromisoformat(
                    weather["timestamp"].replace("Z", "+00:00")
                )

                if observed_at.tzinfo is None:
                    observed_at = observed_at.replace(
                        tzinfo=timezone.utc
                    )

                age_hours = (
                    datetime.now(timezone.utc) - observed_at
                ).total_seconds() / 3600

                weather_status = (
                    "STALE DATA"
                    if age_hours > 2
                    else "RECENT DATA"
                )

                weather_display = html.Div([

                    html.P(
                        f"Area: {area}"
                    ),

                    html.P(
                        f"Temperature: {weather.get('temperature', 'N/A')} °C"
                    ),

                    #html.P(
                    #    f"Humidity: {weather.get('humidity', 'N/A')} %"
                    #),

                    html.P(
                        f"Wind speed: {weather.get('wind_speed', 'N/A')} m/s"
                    ),

                    html.P(
                        f"Observation timestamp: {weather.get('timestamp', 'N/A')}"
                    ),

                    html.P(
                        f"Observation age: {age_hours:.1f} hours"
                    ),

                    html.P(
                        f"Data status: {weather_status}",
                        style={
                            "color": "red" if age_hours > 2 else "green",
                            "fontWeight": "bold"
                        }
                    )

                ])

            # ------------------------------------------
            # PREDICTION DISPLAY
            # ------------------------------------------

            if prediction is None:

                prediction_display = "Waiting for prediction data..."

            else:

                prediction_display = html.Div([

                    html.P(
                        f"Area: {area}"
                    ),

                    html.P(
                        f"Predicted electricity price: "
                        f"{prediction.get('prediction', 'N/A')} "
                        f"{prediction.get('unit', '')}"
                    ),

                    html.P(
                        f"Target hour: "
                        f"{prediction.get('target_hour', 'N/A')}"
                    ),

                    html.P(
                        f"Model version: "
                        f"{prediction.get('model_version', 'N/A')}"
                    ),

                    html.P(
                        f"Issued at: "
                        f"{prediction.get('issued_at', 'N/A')}"
                    ),

                    html.P(
                        f"Source: {prediction.get('source', 'Unknown')}"
                    )

                ])

            return weather_display, prediction_display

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
                for days in [1, 7, 30]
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
        # ENERGY AND WEATHER GRAPH
        # ----------------------------------------------

        @self.app.callback(
            Output("historical-graph", "figure"),
            Input("data-refresh", "n_intervals"),
            Input("electricity-range", "data"),
            Input("selected-area", "data")
        )
        def update_energy_weather_graph(n, days, area):

            days = days or 7
            area = area or "DK1"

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

                figure.add_trace(
                    go.Scatter(
                        x=timestamps,
                        y=temperature,
                        name="Temperature",
                        mode="lines"
                    ),
                    secondary_y=False
                )

                figure.add_trace(
                    go.Scatter(
                        x=timestamps,
                        y=wind_speed,
                        name="Wind Speed",
                        mode="lines"
                    ),
                    secondary_y=False
                )

                figure.add_trace(
                    go.Scatter(
                        x=timestamps,
                        y=wind_production,
                        name="Wind Production",
                        mode="lines"
                    ),
                    secondary_y=True
                )

                figure.add_trace(
                    go.Scatter(
                        x=timestamps,
                        y=solar_production,
                        name="Solar Production",
                        mode="lines"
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

            return figure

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

        self.start_websockets()

        try:

            self.app.run(
                debug=True,
                host="127.0.0.1",
                port=8050,
                use_reloader=False
            )

        finally:

            self.stop_event.set()

            if self.weather_thread:
                self.weather_thread.join(timeout=3)

            if self.prediction_thread:
                self.prediction_thread.join(timeout=3)


# ------------------------------------------------------
# MAIN
# ------------------------------------------------------

if __name__ == "__main__":

    dashboard = WeatherDashboard()
    dashboard.run()
