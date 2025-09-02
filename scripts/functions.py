'''
Various functions
'''
import pandas as pd
import psycopg2, os
import numpy as np
import logging, h3
from confluent_kafka import Producer
from sqlalchemy import create_engine
import streamlit as st
from vaulttest import db_connection_str

db_str = db_connection_str

# Logging config
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# check why kafka message not going, abhi topics main dekh raha hai.
def delivery_report(err, msg):
    if err is not None:
        logger.error(f'Message delivery failed: {err}')

def create_kafka_producer():
    '''Gives conf for producer'''
    conf = {
        'bootstrap.servers': 'localhost:29092',
        'client.id': 'earthquake-producer',
        'acks': 'all',
        'retries': 5,
        'delivery.timeout.ms': 10000
    }
    return Producer(conf)


def store_in_postgres(df, db_str):
    if df.empty:
        logger.info("No records to insert into PostgreSQL")
        return
    db_connection_str = db_str
    engine = create_engine(db_connection_str)
    try:
        df.to_sql('consumertable', engine, if_exists='append', index=False)
        logger.info(f"Inserted {len(df)} records into PostgreSQL (consumertable)")
    except Exception as e:
        logger.error(f"PostgreSQL insert error: {e}")


def connect():
    '''Make connections with postgresdb'''
    conn = None
    try:
        logger.info('Connecting . . ')
        conn = psycopg2.connect(host = 'localhost', database = 'db', user = 'root', password = 'root')
        conn.autocommit = True
    except psycopg2.DatabaseError as err:
        logger.error(f'Faced error : {err}')
    return conn

def sql_to_df(conn, query, column):
    '''Get the postgres db using query'''
    cursor = conn.cursor()
    try:
        cursor.execute(query)
    except psycopg2.DatabaseError as err:
        logger.error(f'Faced error : {err}')
    tuplist = cursor.fetchall()
    cursor.close()
    df = pd.DataFrame(tuplist, columns= column)
    return df

def load_agg_data(db_str):
    #db_str = 'postgresql://root:root@localhost:5432/db'
    engine = create_engine(db_str)
    query = 'SELECT * FROM aggregated_data;'
    return pd.read_sql(query,engine)

# get polygon
def h3_to_polygon(h3_index):
    return h3.cell_to_boundary(h3_index)

# get lat, lng
def h3_to_lat_lng(h3_index):
    return h3.cell_to_latlng(h3_index)

def show_latest_events(df, max_rows=5):
    if "end_date" not in df.columns:
        st.warning("No 'end_date' column found in data.")
        return

    df["end_date"] = pd.to_datetime(df["end_date"], errors='coerce')
    latest_df = df.dropna(subset=["end_date"]).sort_values("end_date", ascending=False).head(max_rows)

    st.markdown("### Latest Earthquake Events")
    st.table(latest_df[["end_date", "count", "avg_mag", "h3_index"]].reset_index(drop = True).rename(columns={
        "end_date": "Time", "count": "No. of Events",
        "avg_mag": "Avg. Magnitude", "h3_index": "H3 Cell"
    }))

# transform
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