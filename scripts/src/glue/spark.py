from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType
from pyspark import SparkContext
import h3
import pandas as pd
from datetime import datetime
from sqlalchemy import create_engine, text
from awsglue.context import GlueContext

sc = SparkContext()
GlueContext = GlueContext(sc)
spark = GlueContext.spark_session

def load_agg_data(db_str):
    #db_str = 'postgresql://root:root@localhost:5432/db'
    engine = create_engine(db_str)
    query = text("SELECT feature_id,latitude,longitude,mag,depth,place,time,updated,tsunami,type,felt FROM consumertable")
    return pd.read_sql_query(query,engine.connect())
# Create Spark session
spark = SparkSession.builder \
    .appName("EarthquakeAggregation") \
    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.4") \
    .getOrCreate()

PG_URL = "jdbc:postgresql://host.docker.internal:5432/db"
PG_PROPERTIES = {"user": "root", "password": "root", "driver": "org.postgresql.Driver"}


# --- UDFs ---
@F.udf(StringType())
def geoh3(lat, lng, resolution=4):
    try:
        return h3.latlng_to_cell(lat, lng, resolution)
    except Exception:
        return None

@F.udf(StringType())
def extract_country(place):
    if not place:
        return None
    parts = place.split(',')
    country = parts[-1].strip() if len(parts) > 1 else place.strip()
    us_states = ["Alabama","Alaska","Arizona","Arkansas","California","Colorado","Connecticut","Delaware",
                 "Florida","Georgia","Hawaii","Idaho","Illinois","Indiana","Iowa","Kansas","Kentucky",
                 "Louisiana","Maine","Maryland","Massachusetts","Michigan","Minnesota","Mississippi",
                 "Missouri","Montana","Nebraska","Nevada","New Hampshire","New Jersey","New Mexico",
                 "New York","North Carolina","North Dakota","Ohio","Oklahoma","Oregon","Pennsylvania",
                 "Rhode Island","South Carolina","South Dakota","Tennessee","Texas","Utah","Vermont",
                 "Virginia","Washington","West Virginia","Wisconsin","Wyoming"]
    return "United States" if country in us_states else country

# --- Read source table ---
#df = spark.read.format(PG_URL, "consumertable", PG_PROPERTIES)

#df = spark.read.jdbc(PG_URL, "consumertable", properties = PG_PROPERTIES)
dbs = 'postgresql://root:root@host.docker.internal:5432/db'
dff = load_agg_data(dbs)
df = spark.createDataFrame(dff)

# Clean numeric types
df = df.withColumn("mag", F.col("mag").cast("double")) \
       .withColumn("depth", F.col("depth").cast("double")) \
       .withColumn("felt", F.col("felt").cast("double")) \
       .withColumn("tsunami", F.col("tsunami").cast("int"))

# epoch 2 datetime
df = df.withColumn("time_datetime", F.from_unixtime(F.col("time")/1000).cast("timestamp")) \
       .withColumn("updated_datetime", F.from_unixtime(F.col("updated")/1000).cast("timestamp"))

# Extract country + h3
df = df.withColumn("country", extract_country(F.col("place"))) \
       .withColumn("h3_index", geoh3(F.col("latitude"), F.col("longitude"))) \
       .withColumn("year_time", F.year(F.col("time_datetime")))

# Generate magnitude bins
for i in range(10):
    col_name = f"m{i+1}"
    if i < 9:
        df = df.withColumn(col_name, F.when((F.col("mag") >= i) & (F.col("mag") < i+1), 1).otherwise(0))
    else:
        df = df.withColumn(col_name, F.when(F.col("mag") >= 9, 1).otherwise(0))

agg_df = df.groupBy("h3_index", "year_time").agg(
    F.count("feature_id").alias("count"),
    F.sum(F.when(F.col("tsunami") == 1, 1).otherwise(0)).alias("tsunami_count"),
    F.sum(F.when(F.col("type") == "earthquake", 1).otherwise(0)).alias("type_earthquake"),
    F.avg("depth").alias("avg_depth"),
    F.max("depth").alias("max_depth"),
    F.avg("mag").alias("avg_mag"),
    F.max("mag").alias("max_mag"),
    F.max("felt").alias("max_felt"),
    F.avg("felt").alias("avg_felt"),
    F.min("time_datetime").alias("start_date"),
    F.max("time_datetime").alias("end_date"),
    F.first("country").alias("country")
)

mag_bin_cols = [f"m{i+1}" for i in range(10)]
for col_name in mag_bin_cols:
    agg_df = agg_df.join(
        df.groupBy("h3_index", "year_time").agg(F.sum(col_name).alias(col_name)),
        on=["h3_index", "year_time"],
        how="left"
    )

agg_df.write.jdbc(PG_URL, "aggregated_data", mode="append", properties=PG_PROPERTIES)