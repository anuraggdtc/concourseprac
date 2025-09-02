'''
Converts the Table of a Postgresql DB to a new Table with transformed columns.
'''



from vaulttest import db_connection_str
import pandas as pd
import h3, os
from sqlalchemy import create_engine, text
from functions import connect, sql_to_df, logger
from datetime import datetime
from time import sleep

CHECK_INTERVAL = 60  # Seconds between transformation runs (adjust as needed)

def table_exists(engine):
    """Create aggregated_data table if it does not exist"""
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS aggregated_data (
        h3_index TEXT,
        year_time INT,
        count INT,
        tsunami_count INT,
        type_earthquake INT,
        avg_depth FLOAT,
        max_depth FLOAT,
        avg_mag FLOAT,
        max_mag FLOAT,
        max_felt FLOAT,
        avg_felt FLOAT,
        start_date TIMESTAMP,
        end_date TIMESTAMP,
        country TEXT,
        m1 INT,
        m2 INT,
        m3 INT,
        m4 INT,
        m5 INT,
        m6 INT,
        m7 INT,
        m8 INT,
        m9 INT,
        m10 INT
    );
    """
    with engine.begin() as conn:
        conn.execute(text(create_table_sql))

def epoch_to_datetime(epoch_ms):
    try:
        if pd.isna(epoch_ms) or epoch_ms is None:
            return None
        return datetime.fromtimestamp(epoch_ms / 1000.0).strftime('%Y-%m-%d %H:%M:%S')
    except (ValueError, TypeError, OverflowError) as e:
        logger.error(f"Error converting epoch {epoch_ms} to datetime: {e}")
        return None

def extract_country(place):
    if not isinstance(place, str) or not place:
        return None
    
    parts = place.split(',')
    country = parts[-1].strip() if len(parts) > 1 else place.strip()

    us_states = ["Alabama", "Alaska", "Arizona", "Arkansas", "California", "Colorado", "Connecticut", "Delaware", "Florida", "Georgia", "Hawaii", "Idaho", "Illinois", "Indiana", "Iowa", "Kansas", "Kentucky", "Louisiana", "Maine", "Maryland", "Massachusetts", "Michigan", "Minnesota", "Mississippi", "Missouri", "Montana", "Nebraska", "Nevada", "New Hampshire", "New Jersey", "New Mexico", "New York", "North Carolina", "North Dakota", "Ohio", "Oklahoma", "Oregon", "Pennsylvania", "Rhode Island", "South Carolina", "South Dakota", "Tennessee", "Texas", "Utah", "Vermont", "Virginia", "Washington", "West Virginia", "Wisconsin", "Wyoming"]
    if country in us_states:
        return 'United States'
    return country

def generate_magnitude_bins(df):
    for i in range(10):
        col_name = f"m{i+1}"
        df[col_name] = ((df['mag'] >= i) & (df['mag'] < i + 1)).astype(int)
    return df

def geoh3(lat, lng, resolution=4):
    try:
        return h3.latlng_to_cell(lat, lng, resolution)
    except Exception as e:
        logger.error(f"Error generating H3 index for lat={lat}, lng={lng}: {e}")
        return None

def enforce_numeric_types(df):
    numeric_cols = ['depth', 'mag', 'felt', 'tsunami']
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors='coerce')
    return df

def get_last_processed_time():
    try:
        engine = create_engine(db_connection_str)
        query = "SELECT MAX(end_date) AS last_time FROM aggregated_data;"
        last_time = pd.read_sql(query, engine)['last_time'].iloc[0]
        if last_time:
            # Convert back to epoch milliseconds for comparison
            return pd.to_datetime(last_time).timestamp() * 1000
        return 0
    except Exception as e:
        logger.error(f"Error retrieving last processed time: {e}")
        return 0

def transform():
    last_processed_time = get_last_processed_time()
    
    while True:
        try:
            logger.info("Starting transformation and aggregation...")
            query = """
                SELECT feature_id, latitude, longitude, mag, depth, place, time,
                       updated, tsunami, type, felt
                FROM consumertable
                WHERE time > %s;
            """ % last_processed_time
            
            conn = connect()
            df = sql_to_df(conn, query, [
                'feature_id', 'latitude', 'longitude', 'mag', 'depth', 'place', 'time',
                'updated', 'tsunami', 'type', 'felt'
            ])
            
            if df.empty:
                logger.info("No new data to process. Waiting for next check.")
                sleep(CHECK_INTERVAL)
                continue
            df = enforce_numeric_types(df)
            
            # Drop rows with missing mag or depth
            df = df.dropna(subset=['mag', 'depth'])
            
            # epoch datetime
            df['time_datetime'] = df['time'].apply(epoch_to_datetime)
            df['updated_datetime'] = df['updated'].apply(epoch_to_datetime)
            
            # Extract country from place
            df['country'] = df['place'].apply(extract_country)
            
            df['h3_index'] = df.apply(lambda row: geoh3(lat=row['latitude'], lng=row['longitude'], resolution=4), axis=1)
            df = df.dropna(subset=['h3_index'])
            df = generate_magnitude_bins(df)

            # get yr
            df['year_time'] = pd.to_datetime(df['time'], unit='ms').dt.year

            # Aggregate data
            agg_df = df.groupby(['h3_index', 'year_time']).agg(
                count=('feature_id', 'count'),
                tsunami_count=('tsunami', lambda x: (x == 1).sum()),
                type_earthquake=('type', lambda x: (x == 'earthquake').sum()),
                avg_depth=('depth', 'mean'),
                max_depth=('depth', 'max'),
                avg_mag=('mag', 'mean'),
                max_mag=('mag', 'max'),
                max_felt=('felt', 'max'),
                avg_felt=('felt', 'mean'),
                start_date=('time_datetime', 'min'),
                end_date=('time_datetime', 'max'),
                country=('country', 'first')
            ).reset_index()

            # Add magnitude bin sums
            mag_bin_cols = [f"m{i+1}" for i in range(10)]
            mag_bins_agg = df.groupby(['h3_index', 'year_time'])[mag_bin_cols].sum().reset_index()
            agg_df = agg_df.merge(mag_bins_agg, on=['h3_index', 'year_time'], how='left')

           
            
            if agg_df.empty:
                logger.info("No new aggregations to insert after duplicate check. Waiting for next check.")
                sleep(CHECK_INTERVAL)
                continue

            # Write 2 table
            logger.info("Aggregation complete. Writing to PostgreSQL...")
            engine = create_engine(db_connection_str)
            table_exists(engine)
            with engine.begin() as conn:
                for _, row in agg_df[['h3_index', 'year_time']].drop_duplicates().iterrows():
                    conn.execute(
                        text("DELETE FROM aggregated_data WHERE h3_index=:h AND year_time=:y"),
                        {"h": row['h3_index'], "y": row['year_time']}
                    )
                agg_df.to_sql('aggregated_data', conn, if_exists='append', index=False)
            logger.info(f"Aggregated data written. Rows: {len(agg_df)}")
            

            if not df.empty:
                last_processed_time = df['time'].max()
            
            sleep(CHECK_INTERVAL)

        except Exception as e:
            logger.error(f"Error during transformation: {e}")
            sleep(CHECK_INTERVAL)
        except KeyboardInterrupt:
            logger.info("Transformation script interrupted. Exiting.")
            break

if __name__ == "__main__":
    transform()
'''

import pandas as pd
import h3
from sqlalchemy import create_engine, text
from functions import connect, sql_to_df, logger

db_connection_str = 'postgresql://root:root@localhost:5432/db'


def generate_magnitude_bins(df):
    for i in range(10):
        col_name = f"m{i+1}"
        df[col_name] = ((df['mag'] >= i) & (df['mag'] < i + 1)).astype(int)
    return df


def geoh3(lat, lng, resolution):
    return h3.latlng_to_cell(lat, lng, resolution)


def enforce_numeric_types(df):
    numeric_cols = ['depth', 'mag', 'felt', 'tsunami']
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors='coerce')
    return df


def table_exists(engine):
    """Create aggregated_data table if it does not exist"""
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS aggregated_data (
        h3_index TEXT,
        year_time INT,
        count INT,
        tsunami_count INT,
        type_earthquake INT,
        avg_depth FLOAT,
        max_depth FLOAT,
        avg_mag FLOAT,
        max_mag FLOAT,
        max_felt FLOAT,
        avg_felt FLOAT,
        start_date TIMESTAMP,
        end_date TIMESTAMP,
        country TEXT,
        m1 INT,
        m2 INT,
        m3 INT,
        m4 INT,
        m5 INT,
        m6 INT,
        m7 INT,
        m8 INT,
        m9 INT,
        m10 INT
    );
    """
    with engine.begin() as conn:
        conn.execute(text(create_table_sql))


def transform():
    try:
        logger.info("Starting aggregation using pandas...")

        query = """
            SELECT feature_id, latitude, longitude, mag, depth, place, time, year_time,
                   tsunami, type, felt, country
            FROM cleaned_data;
        """

        conn = connect()
        df = sql_to_df(conn, query, [
            'feature_id', 'latitude', 'longitude', 'mag', 'depth', 'place', 'time',
            'year_time', 'tsunami', 'type', 'felt', 'country'
        ])
        if df.empty:
            logger.info("No new data to process. Exiting.")
            return

        df = enforce_numeric_types(df)
        df = df.dropna(subset=['mag', 'depth'])
        df['h3_index'] = df.apply(lambda row: geoh3(lat=row['latitude'], lng=row['longitude'], resolution=4), axis=1)
        df = generate_magnitude_bins(df)

        agg_df = df.groupby(['h3_index', 'year_time']).agg(
            count=('feature_id', 'count'),
            tsunami_count=('tsunami', lambda x: (x == 1).sum()),
            type_earthquake=('type', lambda x: (x == 'earthquake').sum()),
            avg_depth=('depth', 'mean'),
            max_depth=('depth', 'max'),
            avg_mag=('mag', 'mean'),
            max_mag=('mag', 'max'),
            max_felt=('felt', 'max'),
            avg_felt=('felt', 'mean'),
            start_date=('time', 'min'),
            end_date=('time', 'max'),
            country=('country', 'first')
        ).reset_index()

        # Add mag bin (sums)
        mag_bin_cols = [f"m{i+1}" for i in range(10)]
        mag_bins_agg = df.groupby(['h3_index', 'year_time'])[mag_bin_cols].sum().reset_index()
        agg_df = agg_df.merge(mag_bins_agg, on=['h3_index', 'year_time'], how='left')

        logger.info("Aggregation complete. Writing to PostgreSQL...")

        engine = create_engine(db_connection_str)
        table_exists(engine)  

        with engine.begin() as connection:
            # --- FIX: remove old aggregates for same (h3_index, year_time) ---
            for _, row in agg_df[['h3_index', 'year_time']].drop_duplicates().iterrows():
                connection.execute(
                    text("DELETE FROM aggregated_data WHERE h3_index=:h AND year_time=:y"),
                    {"h": row['h3_index'], "y": row['year_time']}
                )
            # ---------------------------------------------------------------
            agg_df.to_sql('aggregated_data', connection, if_exists='append', index=False)

        logger.info(f"Aggregated data written. Rows: {len(agg_df)}")

    except Exception as e:
        logger.error(f"Error during aggregation: {e}")
    except KeyboardInterrupt as ke:
        logger.error(f"Interrupted error : {ke}")


if __name__ == "__main__":
    transform()

'''