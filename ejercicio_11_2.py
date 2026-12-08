import findspark
findspark.init()

from pyspark.sql import SparkSession
from pyspark import SparkConf, SparkContext
from pyspark.sql.functions import from_json, col, explode, lower

conf = SparkConf()
conf.setMaster("local[2]")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

# Initialize Spark Session for Structured Streaming
app_name = "activity2_11_2" + "_acortesig_dsolanol"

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

# One row per hashtag, normalised to lower case, and a running count
hashtags_df = toots \
    .select(from_json(col("value").cast("string"), schema).alias("parsed_value")) \
    .filter(col("parsed_value.reblog").isNull() & col("parsed_value.id").isNotNull()) \
    .select(explode(col("parsed_value.tags")).alias("tag")) \
    .select(lower(col("tag.name")).alias("hashtag")) \
    .filter(col("hashtag").isNotNull() & (col("hashtag") != "")) \
    .groupBy("hashtag") \
    .count() \
    .orderBy(col("count").desc())

# Razonamiento del modo de salida (outputMode="complete"):
# 1. Se realiza una agregación acumulativa sin watermark desde el inicio de la consulta;
#    el modo 'append' no está soportado para agregaciones sin watermark.
# 2. Aunque 'update' permite agregaciones acumulativas, Spark Structured Streaming solo
#    permite aplicar ordenación global (orderBy) sobre DataFrames agregados cuando se
#    utiliza el modo 'complete', ya que necesita reescribir toda la tabla ordenada en
#    cada micro-lote para mostrar el ranking global actualizado de los 15 hashtags.

try:
    # Open stream to console (you need to execute it in a terminal to see the output)
    query = hashtags_df \
        .writeStream \
        .outputMode("complete") \
        .format("console") \
        .option("truncate", "false") \
        .option("numRows", 15) \
        .trigger(processingTime="10 seconds") \
        .start()

    query.awaitTermination()
except KeyboardInterrupt:
    query.stop()
    spark.stop()
    sc.stop()