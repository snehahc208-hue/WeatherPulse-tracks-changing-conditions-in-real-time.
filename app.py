import json
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st
import streamlit.components.v1 as components


BASE_DIR = Path(__file__).resolve().parent
DATA_FILE = BASE_DIR / "data.csv"
SAMPLE_FILE = BASE_DIR / "weather.csv"
KAGGLE_FILES = [
    BASE_DIR / "daily_weather_data.csv",
    BASE_DIR / "DailyDelhiClimateTrain.csv",
    BASE_DIR / "DailyDelhiClimateTest.csv",
    BASE_DIR / "weatherHistory.csv",
    BASE_DIR / "dataset" / "daily_weather_data.csv",
    BASE_DIR / "dataset" / "DailyDelhiClimateTrain.csv",
    BASE_DIR / "dataset" / "DailyDelhiClimateTest.csv",
    BASE_DIR / "dataset" / "weatherHistory.csv",
    BASE_DIR / "datasets" / "daily_weather_data.csv",
    BASE_DIR / "datasets" / "DailyDelhiClimateTrain.csv",
    BASE_DIR / "datasets" / "DailyDelhiClimateTest.csv",
    BASE_DIR / "datasets" / "weatherHistory.csv",
]

REFRESH_SECONDS = 10
ROLLING_WINDOW = 3
STATIC_CACHE_SECONDS = 3600
MAX_RAW_CHART_POINTS = 4000
KAGGLE_WEATHER_HISTORY_CITY = "Szeged, Hungary"

COLUMN_ALIASES = {
    "timestamp": [
        "timestamp",
        "date",
        "datetime",
        "time",
        "dt",
        "Formatted Date",
        "Date",
        "DATE",
    ],
    "city": [
        "city",
        "city_name",
        "City",
        "CITY",
        "name",
        "station",
        "location",
    ],
    "temperature": [
        "temperature",
        "temp",
        "meantemp",
        "avg_temp_c",
        "tavg",
        "Temp_Mean",
        "Temperature",
        "Temperature (C)",
        "mean_temperature",
    ],
    "humidity": [
        "humidity",
        "Humidity",
        "relative_humidity",
        "Relative Humidity",
        "rhum",
    ],
    "rainfall": [
        "rainfall",
        "rain",
        "precipitation",
        "precipitation_mm",
        "Precipitation",
        "prcp",
        "Rainfall",
        "Precip Type",
    ],
    "alert": [
        "alert",
        "Alert",
        "weather_alert",
        "Weather Alert",
    ],
}


def get_alert(row):
    if "alert" in row and pd.notna(row["alert"]) and str(row["alert"]).strip():
        return clean_alert(row["alert"])

    if row["temperature"] > 40:
        return "Heat Alert"
    if row["rainfall"] > 10:
        return "Heavy Rain"
    if "humidity" in row and row["humidity"] > 80:
        return "High Humidity Alert"
    return "Normal"


def get_alert_style(alert):
    if alert == "Heat Alert":
        return "🔥 Heat Alert", "alert-red"
    if alert in {"Heavy Rain", "Heavy Rain Alert"}:
        return "🌧 Heavy Rain", "alert-orange"
    if alert == "High Humidity Alert":
        return "High Humidity Alert", "alert-orange"
    return "Normal", "alert-green"


def clean_alert(alert):
    alert_text = str(alert).strip()
    if alert_text == "Heavy Rain Alert":
        return "Heavy Rain"
    return alert_text


def read_csv_safely(path):
    if not path.exists() or path.stat().st_size == 0:
        return pd.DataFrame()

    try:
        return pd.read_csv(path)
    except (pd.errors.EmptyDataError, pd.errors.ParserError, OSError):
        return pd.DataFrame()


def get_mtime(path):
    if not path.exists():
        return None
    return path.stat().st_mtime


def parse_kafka_rows(df):
    if df.empty or "value" not in df.columns:
        return df

    records = []
    for value in df["value"].dropna():
        try:
            records.append(json.loads(value))
        except (json.JSONDecodeError, TypeError):
            continue

    return pd.DataFrame(records)


def find_column(df, canonical_name):
    lower_map = {column.lower().strip(): column for column in df.columns}

    for alias in COLUMN_ALIASES[canonical_name]:
        if alias in df.columns:
            return alias

        normalized_alias = alias.lower().strip()
        if normalized_alias in lower_map:
            return lower_map[normalized_alias]

    return None


def convert_rainfall(series):
    numeric_rainfall = pd.to_numeric(series, errors="coerce")
    if numeric_rainfall.notna().any():
        return numeric_rainfall.fillna(0)

    return series.astype(str).str.lower().eq("rain").astype(int)


def find_dataset_city(df, default_city="Delhi"):
    if "Summary" in df.columns:
        return KAGGLE_WEATHER_HISTORY_CITY
    return default_city


def normalize_columns(df):
    if df.empty:
        return pd.DataFrame()

    normalized = pd.DataFrame()

    for column_name in ["timestamp", "city", "temperature", "humidity", "rainfall", "alert"]:
        source_column = find_column(df, column_name)
        if source_column is not None:
            normalized[column_name] = df[source_column]

    if "city" not in normalized.columns:
        normalized["city"] = find_dataset_city(df)

    if "rainfall" in normalized.columns:
        normalized["rainfall"] = convert_rainfall(normalized["rainfall"])

    return normalized


def prepare_weather_data(df):
    df = normalize_columns(df)
    required_columns = {"temperature", "humidity", "rainfall", "city"}

    if df.empty or not required_columns.issubset(df.columns):
        return pd.DataFrame()

    df = df.copy()

    if "timestamp" not in df.columns:
        df["timestamp"] = pd.date_range(
            end=pd.Timestamp.now(),
            periods=len(df),
            freq=f"{REFRESH_SECONDS}s",
        )

    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce", utc=True)
    df["temperature"] = pd.to_numeric(df["temperature"], errors="coerce")
    df["humidity"] = pd.to_numeric(df["humidity"], errors="coerce")
    df["rainfall"] = pd.to_numeric(df["rainfall"], errors="coerce")
    df["city"] = df["city"].astype(str)

    df = df.dropna(subset=["timestamp", "temperature", "humidity", "rainfall", "city"])
    df = df.sort_values("timestamp").reset_index(drop=True)

    if df.empty:
        return pd.DataFrame()

    if df["humidity"].max() <= 1.5:
        df["humidity"] = df["humidity"] * 100

    df["alert"] = df.apply(get_alert, axis=1)
    df["temperature_rolling_avg"] = df.groupby("city")["temperature"].transform(
        lambda series: series.rolling(window=ROLLING_WINDOW, min_periods=1).mean()
    )

    return df


@st.cache_data(ttl=REFRESH_SECONDS)
def load_live_data(file_mtime):
    live_df = prepare_weather_data(parse_kafka_rows(read_csv_safely(DATA_FILE)))
    return live_df


@st.cache_data(ttl=STATIC_CACHE_SECONDS)
def load_static_data(path_text, file_mtime):
    return prepare_weather_data(read_csv_safely(Path(path_text)))


def load_weather_data():
    live_df = load_live_data(get_mtime(DATA_FILE))
    if not live_df.empty:
        return live_df, "Live Kafka data", True

    sample_df = load_static_data(str(SAMPLE_FILE), get_mtime(SAMPLE_FILE))
    if not sample_df.empty:
        return sample_df, "weather.csv", False

    for kaggle_file in KAGGLE_FILES:
        kaggle_df = load_static_data(str(kaggle_file), get_mtime(kaggle_file))
        if not kaggle_df.empty:
            return kaggle_df, f"Kaggle dataset: {kaggle_file.name}", False

    return pd.DataFrame(), "No data", False


def schedule_refresh():
    refresh_ms = REFRESH_SECONDS * 1000
    components.html(
        f"""
        <script>
            setTimeout(function () {{
                window.parent.location.reload();
            }}, {refresh_ms});
        </script>
        """,
        height=0,
    )


def add_styles():
    st.markdown(
        """
        <style>
        .alert-box {
            border-radius: 8px;
            color: white;
            font-size: 1.1rem;
            font-weight: 700;
            margin: 0.75rem 0 1.25rem;
            padding: 0.9rem 1rem;
        }
        .alert-red { background: #b42318; }
        .alert-orange { background: #b54708; }
        .alert-green { background: #087443; }
        </style>
        """,
        unsafe_allow_html=True,
    )


def get_date_bounds(df, is_live):
    min_date = df["timestamp"].min().date()
    max_date = df["timestamp"].max().date()

    if is_live or (max_date - min_date).days <= 365:
        return min_date, max_date

    return max_date - pd.Timedelta(days=365), max_date


def filter_data(df, city, start_date, end_date):
    start_ts = pd.Timestamp(start_date, tz="UTC")
    end_ts = pd.Timestamp(end_date, tz="UTC") + pd.Timedelta(days=1)

    city_filter = df["city"].notna() if city == "All Cities" else df["city"] == city

    return df[
        city_filter
        & (df["timestamp"] >= start_ts)
        & (df["timestamp"] < end_ts)
    ].copy()


def aggregate_data(df, frequency):
    if frequency == "Raw":
        aggregated = df.copy()
    else:
        rule = {"Daily": "D", "Weekly": "W", "Monthly": "ME"}[frequency]
        aggregated = (
            df.groupby(["city", pd.Grouper(key="timestamp", freq=rule)], observed=True)
            .agg(
                temperature=("temperature", "mean"),
                humidity=("humidity", "mean"),
                rainfall=("rainfall", "sum"),
                alert=("alert", "last"),
            )
            .dropna(subset=["temperature", "humidity", "rainfall"])
            .reset_index()
        )

    if aggregated.empty:
        return aggregated

    aggregated["alert"] = aggregated.apply(get_alert, axis=1)
    aggregated["temperature_rolling_avg"] = aggregated.groupby("city")[
        "temperature"
    ].transform(lambda series: series.rolling(window=ROLLING_WINDOW, min_periods=1).mean())

    return aggregated


def render_sidebar(df, source, is_live):
    st.sidebar.header("Controls")
    st.sidebar.caption(source)

    if is_live:
        if st.sidebar.button("Refresh now", use_container_width=True):
            st.rerun()

        auto_refresh = st.sidebar.checkbox("Auto-refresh live data", value=False)
        st.sidebar.caption(f"Auto-refresh interval: {REFRESH_SECONDS} seconds")
        if auto_refresh:
            schedule_refresh()

    cities = sorted(df["city"].unique())
    if source == "weather.csv":
        cities = ["All Cities", *cities]
    selected_city = st.sidebar.selectbox("City", cities)

    city_df = df if selected_city == "All Cities" else df[df["city"] == selected_city]
    min_date = city_df["timestamp"].min().date()
    max_date = city_df["timestamp"].max().date()
    default_start, default_end = get_date_bounds(city_df, is_live)

    selected_range = st.sidebar.date_input(
        "Date range",
        value=(default_start, default_end),
        min_value=min_date,
        max_value=max_date,
    )

    if isinstance(selected_range, tuple) and len(selected_range) == 2:
        start_date, end_date = selected_range
    else:
        start_date, end_date = default_start, default_end

    if is_live or source == "weather.csv" or len(city_df) <= 100:
        frequency_options = ["Raw", "Daily", "Weekly", "Monthly"]
        default_frequency_index = 0
    else:
        frequency_options = ["Daily", "Weekly", "Monthly", "Raw"]
        default_frequency_index = 1
    frequency = st.sidebar.radio(
        "Graph resolution",
        frequency_options,
        index=default_frequency_index,
        horizontal=True,
    )

    return selected_city, start_date, end_date, frequency


def render_kpis(summary_df, raw_df):
    latest = raw_df.iloc[-1]
    alert_text, alert_class = get_alert_style(latest["alert"])

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("City", latest["city"])
    col2.metric("Temperature", f"{latest['temperature']:.1f} °C")
    col3.metric("Humidity", f"{latest['humidity']:.1f}%")
    col4.metric("Rainfall", f"{latest['rainfall']:.1f} mm")

    st.markdown(
        f'<div class="alert-box {alert_class}">{latest["city"]}: {alert_text}</div>',
        unsafe_allow_html=True,
    )

    st.caption(
        f"Latest exact reading: {latest['timestamp']:%Y-%m-%d %H:%M:%S} | "
        f"Average temperature in selected view: {summary_df['temperature'].mean():.1f} °C | "
        f"Total rainfall in selected view: {summary_df['rainfall'].sum():.1f} mm"
    )


def line_chart(df, y_columns, title, y_title):
    chart_df = df[["timestamp", *y_columns]].melt(
        "timestamp",
        var_name="Metric",
        value_name="Value",
    )

    chart = (
        alt.Chart(chart_df)
        .mark_line(point=False)
        .encode(
            x=alt.X("timestamp:T", title="Time"),
            y=alt.Y("Value:Q", title=y_title),
            color=alt.Color("Metric:N", title=None),
            tooltip=[
                alt.Tooltip("timestamp:T", title="Time"),
                alt.Tooltip("Metric:N"),
                alt.Tooltip("Value:Q", format=".2f"),
            ],
        )
        .properties(title=title, height=330)
        .interactive()
    )
    st.altair_chart(chart, use_container_width=True)


def rainfall_chart(df):
    chart = (
        alt.Chart(df)
        .mark_bar(color="#4f9cf9")
        .encode(
            x=alt.X("timestamp:T", title="Time"),
            y=alt.Y("rainfall:Q", title="Rain / precipitation"),
            tooltip=[
                alt.Tooltip("timestamp:T", title="Time"),
                alt.Tooltip("rainfall:Q", title="Rain", format=".2f"),
            ],
        )
        .properties(title="Rainfall", height=260)
        .interactive()
    )
    st.altair_chart(chart, use_container_width=True)


def chart_sample(df):
    if len(df) <= MAX_RAW_CHART_POINTS:
        return df

    step = max(-(-len(df) // MAX_RAW_CHART_POINTS), 1)
    return df.iloc[::step].copy()


def chart_frame(df, columns):
    chart_df = df[["timestamp", *columns]].copy()
    chart_df["timestamp"] = pd.to_datetime(chart_df["timestamp"]).dt.tz_localize(None)
    return chart_df.sort_values("timestamp").set_index("timestamp")


def render_charts_altair(df):
    chart_df = chart_sample(df)

    line_chart(
        chart_df,
        ["temperature", "temperature_rolling_avg"],
        "Temperature Trend",
        "Temperature (°C)",
    )
    line_chart(chart_df, ["humidity"], "Humidity Trend", "Humidity (%)")
    rainfall_chart(chart_df)


def render_charts(df):
    chart_df = chart_sample(df)

    st.subheader("Temperature Trend")
    st.line_chart(
        chart_frame(chart_df, ["temperature", "temperature_rolling_avg"]),
        use_container_width=True,
    )

    st.subheader("Humidity Trend")
    st.line_chart(
        chart_frame(chart_df, ["humidity"]),
        use_container_width=True,
    )

    st.subheader("Rainfall")
    st.bar_chart(
        chart_frame(chart_df, ["rainfall"]),
        use_container_width=True,
    )


def main():
    st.set_page_config(page_title="Kafka Weather Stream", layout="wide")
    add_styles()

    st.title("Kafka Weather Stream")
    df, source, is_live = load_weather_data()

    if df.empty:
        st.info("Waiting for weather data...")
        st.stop()

    selected_city, start_date, end_date, frequency = render_sidebar(df, source, is_live)
    filtered_df = filter_data(df, selected_city, start_date, end_date)

    if filtered_df.empty:
        st.warning("No records found for the selected filters.")
        st.stop()

    graph_df = aggregate_data(filtered_df, frequency)

    if graph_df.empty:
        st.warning("No chart data available for the selected filters.")
        st.stop()

    st.caption(
        f"{source} | City: {selected_city} | {frequency} view | "
        f"{graph_df['timestamp'].min():%Y-%m-%d} to {graph_df['timestamp'].max():%Y-%m-%d}"
    )

    render_kpis(graph_df, filtered_df)
    render_charts(graph_df)

    st.subheader("Latest Records")
    st.dataframe(
        graph_df.tail(20).sort_values("timestamp", ascending=False),
        use_container_width=True,
        hide_index=True,
    )


if __name__ == "__main__":
    main()
