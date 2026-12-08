import os
import requests
import pandas as pd
import time
import sqlite3
import logging
from datetime import datetime
from dotenv import load_dotenv

# ==============================================================================
# ⚙️ SECTION 1: SYSTEM MONITORING & CONFIGURATION
# ==============================================================================
# 1. Master Switchboard Configuration for Python's logging engine
logging.basicConfig(
    level=logging.INFO,  # Drop minor debug noise, track INFO and higher
    format="%(asctime)s [%(levelname)s] %(message)s",  # Structure: Timestamp [LEVEL] Message
    handlers=[
        logging.FileHandler("pipeline.log", encoding="utf-8"),  # Write logs permanently to this file
        logging.StreamHandler()  # Stream live logs to the terminal screen too
    ]
)

# 2. Instantiate our dedicated named logger to isolate our namespace channels
logger = logging.getLogger(__name__)

# Load secrets and set global configurations
load_dotenv()
API_KEY = os.getenv("WEATHER_API_KEY")

WEATHER_API_CONFIGS = {
    "units": "metric",
    "lang": "en"
}


# ==============================================================================
# 🛠️ SECTION 2: EXTRACTION LAYER (ETL - "E")
# ==============================================================================
def extract_weather_data(city, api_key, **extra_settings):
    """Fetches raw JSON data from the weather API using dynamic query parameters."""
    url = "https://api.openweathermap.org/data/2.5/weather"
    query_params = {
        "q": city,
        "appid": api_key
    }
    query_params.update(extra_settings)

    try:
        response = requests.get(url, params=query_params)

        if response.status_code == 200:
            logger.info(f"🎉 Successfully fetched data for {city}!")
            return response.json()
        elif response.status_code == 401:
            logger.error("❌ Error 401: Invalid API Key. Check your .env file.")
            return None
        else:
            logger.error(f"❌ Error {response.status_code} for {city}: Something went wrong.")
            return None

    except Exception as e:
        logger.error(f"❌ Network Error: Could not connect to API. Details: {e}")
        return None


# ==============================================================================
# 🔄 SECTION 3: TRANSFORMATION LAYER (ETL - "T")
# ==============================================================================
def transform_weather_data(raw_json_list):
    """Flattens nested raw JSON logs, filters schema columns, and logs metadata."""
    if not raw_json_list:
        logger.warning("⚠️ No raw data found to transform.")
        return None

    logger.info("🔄 Starting the Transformation Layer...")

    df = pd.json_normalize(raw_json_list)
    all_discovered_keys = df.columns.tolist()

    if 'weather' in all_discovered_keys:
        df['weather_main'] = df['weather'].apply(lambda x: x[0]['main'] if isinstance(x, list) and len(x) > 0 else None)
        df['weather_desc'] = df['weather'].apply(
            lambda x: x[0]['description'] if isinstance(x, list) and len(x) > 0 else None)
        df = df.drop(columns=['weather'])

    rename_map = {
        'name': 'city',
        'sys.country': 'country',
        'main.temp': 'temperature',
        'main.humidity': 'humidity',
        'main.pressure': 'pressure',
        'wind.speed': 'wind_speed',
        'dt': 'api_timestamp'
    }

    safe_rename_map = {k: v for k, v in rename_map.items() if k in df.columns}
    df = df.rename(columns=safe_rename_map)

    keep_cols = ['city', 'country', 'temperature', 'humidity', 'pressure', 'wind_speed', 'weather_main', 'weather_desc',
                 'api_timestamp']
    existing_cols = [col for col in keep_cols if col in df.columns]
    df = df[existing_cols]

    df['transformed_at'] = datetime.utcnow()

    logger.info(f"🎉 Transformation complete! Shaped {len(df)} rows and {len(df.columns)} columns.")
    return df


# ==============================================================================
# 📥 SECTION 4: LOADING LAYER (ETL - "L")
# ==============================================================================
def load_data_to_sqlite(df, db_name="weather_pipeline.db", table_name="current_weather"):
    """Connects to a local relational SQLite database and appends data incrementally."""
    if df is None or df.empty:
        logger.warning("⚠️ No structured data available to load.")
        return

    logger.info(f"📥 Starting the Load Layer (Target: {db_name})...")
    conn = sqlite3.connect(db_name)

    try:
        df.to_sql(table_name, con=conn, if_exists="replace", index=False)
        logger.info(f"🎉 SUCCESS: Loaded {len(df)} rows into SQL table '{table_name}'!")

    except Exception as e:
        logger.error(f"❌ Database Load Error: {e}")

    finally:
        conn.close()
        logger.info("🔌 Database connection closed cleanly.")


# ==============================================================================
# 🚀 SECTION 5: MASTER PIPELINE ORCHESTRATION LOOP
# ==============================================================================
if __name__ == "__main__":
    cities_file = "cities.csv"

    if not os.path.exists(cities_file):
        logger.warning(f"⚠️ Warning: '{cities_file}' not found. Falling back to default list.")
        CITIES = ["London", "Tokyo", "Amman"]
    else:
        logger.info(f"📖 Reading target data source from '{cities_file}'...")
        cities_df = pd.read_csv(cities_file)

        # Slicing the first 50 rows to protect API consumption thresholds
        featured_cities_df = cities_df.head(20)
        CITIES = featured_cities_df['city_name'].tolist()

    logger.info(f"🎯 Target Acquired: Processing a limited cohort of {len(CITIES)} cities.")
    logger.info("-" * 60)

    all_raw_data = []

    # --- STEP 1: EXTRACT LOOP ---
    for city in CITIES:
        raw_data = extract_weather_data(city, API_KEY, **WEATHER_API_CONFIGS)
        if raw_data:
            all_raw_data.append(raw_data)
        time.sleep(1)

    logger.info("--- Extraction Step Complete ---")

    # --- STEP 2: TRANSFORM LAYER ---
    cleaned_df = transform_weather_data(all_raw_data)

    # --- STEP 3: LOAD LAYER ---
    if cleaned_df is not None:
        load_data_to_sqlite(cleaned_df)

    logger.info("🏁 PIPELINE EXECUTION COMPLETE! Data is secured in your base database.")