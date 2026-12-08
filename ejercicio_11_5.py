import findspark
findspark.init()

from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructType, StructField, IntegerType
from pyspark import SparkConf, SparkContext
from pyspark.sql.functions import from_json, col, to_timestamp, struct

# Initialize Spark Context
conf = SparkConf()
conf.setMaster("local[2]")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

# Initialize Spark Session for Structured Streaming
app_name = "activity2_11_5" + "_acortesig_dsolanol" # Replace with your Spark app name must include the username of the members of the group

spark = SparkSession \
    .builder \
    .appName(app_name) \
    .getOrCreate()

# Define schema for the incoming data
schema = StructType([
    StructField("window", StructType([
        StructField("start", StringType(), True),
        StructField("end", StringType(), True)
    ]), True),
    StructField("mastodon_instance", StringType(), True),
    StructField("count", IntegerType(), True)
])

# Define Kafka parameters
toots_original_topic = "activity2acortesig_domains"  # your own topic, fed by exercise 11.4
toots_retoot_topic = "mastodon_toots_retoot_domain"
kafka_bootstrap_servers = "eimtcld3node1:9092"  # Replace with your Kafka bootstrap servers

# Create streaming DataFrame by reading original toots data from Kafka
toots_original = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
    .option("subscribe", toots_original_topic) \
    .option("startingOffsets", "earliest") \
    .load()

# Parse the value column as JSON and apply the schema. Then select the columns we need.
toots_original_df = toots_original\
    .select(from_json(col("value").cast("string"), schema).alias("data")) \
    .select(
        to_timestamp(col("data.window.start")).alias("window_start"),
        to_timestamp(col("data.window.end")).alias("window_end"),
        col("data.mastodon_instance").alias("mastodon_instance"),
        col("data.count").alias("original_count")
    ) \
    .withWatermark("window_end", "1 minute")

# Create streaming DataFrame by reading retoots data from Kafka
toots_retoot = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
    .option("subscribe", toots_retoot_topic) \
    .option("startingOffsets", "earliest") \
    .load()

# Parse the value column as JSON and apply the schema. Then select the columns we need.
toots_retoot_df = toots_retoot\
    .select(from_json(col("value").cast("string"), schema).alias("data")) \
    .select(
        to_timestamp(col("data.window.start")).alias("window_start"),
        to_timestamp(col("data.window.end")).alias("window_end"),
        col("data.mastodon_instance").alias("mastodon_instance"),
        col("data.count").alias("retoots_count")
    ) \
    .withWatermark("window_end", "1 minute")

# Justificación de los watermarks en ambos flujos:
# En un stream-stream join, Spark debe almacenar en memoria (state store) los registros
# de ambos lados a la espera de que llegue su pareja en el otro flujo. Definir un watermark
# en los dos streams acota cuánto tiempo se espera por datos tardíos y permite a Spark
# descartar de memoria las ventanas antiguas ya expiradas, evitando que el estado crezca
# indefinidamente hasta agotar la RAM.

# Join the two streams
toots_join_df = toots_original_df.join(
    toots_retoot_df,
    on=["window_start", "window_end", "mastodon_instance"],
    how="inner"
).select(
    struct(col("window_start").alias("start"), col("window_end").alias("end")).alias("window"),
    col("mastodon_instance"),
    col("original_count"),
    col("retoots_count")
)

try:
    # Start running the query that prints the joined rows to the console
    query = toots_join_df\
            .writeStream \
            .outputMode("append") \
            .format("console") \
            .option("truncate", "false") \
            .trigger(processingTime="1 minute") \
            .option("numRows", 100) \
            .start()

    query.awaitTermination()
except KeyboardInterrupt:
    query.stop()
    spark.stop()
    sc.stop()