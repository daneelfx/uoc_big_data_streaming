import findspark
findspark.init()

from pyspark.sql import SparkSession
from pyspark import SparkConf, SparkContext
from pyspark.sql.functions import from_json, col, regexp_extract, to_timestamp, window

conf = SparkConf()
conf.setMaster("local[2]")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

# Initialize Spark Session for Structured Streaming
app_name = "activity2_11_3" + "_acortesig_dsolanol"

spark = SparkSession \
    .builder \
    .appName(app_name) \
    .getOrCreate()

# Define Kafka parameters
kafka_topic = "mastodon_toots"
kafka_bootstrap_servers = "eimtcld3node1:9092"

# Read a small batch of data from Kafka for schema inference!
batch_df = spark \
    .read \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
    .option("subscribe", kafka_topic) \
    .option("startingOffsets", "earliest") \
    .load() \
    .limit(500)

# Infer schema
schema = spark.read.json(
    batch_df.selectExpr("CAST(value AS STRING)").rdd.map(lambda x: x[0])
).schema

# Create streaming DataFrame by reading data from Kafka
toots = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
    .option("subscribe", kafka_topic) \
    .option("startingOffsets", "latest") \
    .load()

# Event-time aggregation: original toots per instance in 1-minute tumbling windows
counts_df = toots\
    .select(from_json(col("value").cast("string"), schema).alias("parsed_value"))\
    .filter(
        col("parsed_value.reblog").isNull()
        & col("parsed_value.id").isNotNull()
        & col("parsed_value.created_at").isNotNull()
        & col("parsed_value.account.url").isNotNull()
    )\
    .select(
        to_timestamp(col("parsed_value.created_at")).alias("event_time"),
        regexp_extract(col("parsed_value.account.url"), r"https?://([^/]+)", 1).alias("mastodon_instance"),
    )\
    .withWatermark("event_time", "30 seconds")\
    .groupBy(window(col("event_time"), "1 minute"), col("mastodon_instance"))\
    .count()

output_mode = "append"  # Primero con "update" y luego con "append"

try:
    # Open stream to console (you need to execute it in a terminal to see the output)
    query = counts_df \
        .writeStream \
        .outputMode(output_mode) \
        .format("console") \
        .option("truncate", "false") \
        .option("numRows", 30) \
        .trigger(processingTime="10 seconds")\
        .start()

    query.awaitTermination()
except KeyboardInterrupt:
    query.stop()
    spark.stop()
    sc.stop()