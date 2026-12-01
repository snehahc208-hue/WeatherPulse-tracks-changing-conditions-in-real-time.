import random
import time

import streamlit as st


CITIES = ["Mumbai", "Delhi", "Chennai", "Bangalore", "Kolkata"]


def display_metrics(temperature, humidity, rainfall):
    """Render the three main metric cards."""
    col1, col2, col3 = st.columns(3)
    col1.metric("Temperature", f"{temperature} deg C")
    col2.metric("Humidity", f"{humidity} %")
    col3.metric("Rainfall", f"{rainfall} mm")
    print(
        f"[DEBUG] Displayed metrics - temperature={temperature}, "
        f"humidity={humidity}, rainfall={rainfall}"
    )


def display_alert(temperature, humidity, rainfall):
    """Show a weather alert based on the current values."""
    if temperature > 40:
        st.error("Heat Alert: Temperature is above 40 deg C")
        print("[DEBUG] Alert triggered: Heat Alert")
    elif rainfall > 15:
        st.warning("Heavy Rain Alert: Rainfall is above 15 mm")
        print("[DEBUG] Alert triggered: Heavy Rain Alert")
    elif humidity > 80:
        st.warning("High Humidity Alert: Humidity is above 80%")
        print("[DEBUG] Alert triggered: High Humidity Alert")
    else:
        st.success("Normal Conditions")
        print("[DEBUG] Alert triggered: Normal")


def get_random_weather(city):
    """Generate random weather values for the selected city."""
    weather_data = {
        "city": city,
        "temperature": random.randint(20, 45),
        "humidity": random.randint(30, 90),
        "rainfall": random.randint(0, 20),
    }
    print(f"[DEBUG] Generated dashboard data: {weather_data}")
    return weather_data


def main():
    """Render the Streamlit dashboard."""
    st.set_page_config(page_title="Real-Time Weather Monitoring Dashboard")
    st.title("Real-Time Weather Monitoring Dashboard")

    print("[INFO] Rendering Streamlit dashboard")
    selected_city = st.sidebar.selectbox("Select City", CITIES)
    temperature = st.sidebar.slider("Temperature", 0, 50, 30)
    humidity = st.sidebar.slider("Humidity", 0, 100, 60)
    rainfall = st.sidebar.slider("Rainfall", 0, 30, 5)
    auto_refresh = st.sidebar.checkbox("Auto-refresh", value=False)

    st.subheader(f"City: {selected_city}")

    if auto_refresh:
        st.caption("Live simulation is running with 1.5-second refresh intervals.")
        placeholder = st.empty()
        print("[INFO] Auto-refresh enabled")

        # Streamlit reruns the script top-to-bottom, so this loop simulates
        # short-lived live updates within the current run.
        for _ in range(20):
            live_data = get_random_weather(selected_city)
            with placeholder.container():
                display_metrics(
                    live_data["temperature"],
                    live_data["humidity"],
                    live_data["rainfall"],
                )
                display_alert(
                    live_data["temperature"],
                    live_data["humidity"],
                    live_data["rainfall"],
                )
            time.sleep(1.5)
    else:
        print("[INFO] Auto-refresh disabled, showing sidebar values")
        display_metrics(temperature, humidity, rainfall)
        display_alert(temperature, humidity, rainfall)


if __name__ == "__main__":
    main()
