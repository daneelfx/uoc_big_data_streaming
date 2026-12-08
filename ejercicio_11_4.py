import findspark
findspark.init()

from pyspark.sql import SparkSession
from pyspark import SparkConf, SparkContext
from pyspark.sql.functions import from_json, col, regexp_extract, to_timestamp, window, to_json, struct

conf = SparkConf()
conf.setMaster("local[2]")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")

# Initialize Spark Session for Structured Streaming
app_name = "activity2_11_4" + "_acortesig_dsolanol" # Replace with your Spark app name must include the username of the members of the group

spark = SparkSession \
    .builder \
    .appName(app_name) \
    .getOrCreate()

# Define Kafka parameters
kafka_topic = "mastodon_toots"
kafka_bootstrap_servers = "eimtcld3node1:9092"  # Replace with your Kafka bootstrap servers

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
schema = spark.read.json(batch_df.selectExpr("CAST(value AS STRING)").rdd.map(lambda x: x[0])).schema

# Create streaming DataFrame by reading data from Kafka
toots = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
    .option("subscribe", kafka_topic) \
    .option("startingOffsets", "latest") \
    .load()

# Event-time aggregation (the same as in exercise 11.3)
counts_df = toots\
    .select(from_json(col("value").cast("string"), schema).alias("parsed_value")) \
    .filter(col("parsed_value.reblog").isNull() & col("parsed_value.created_at").isNotNull()) \
    .select(
        to_timestamp(col("parsed_value.created_at")).alias("event_time"),
        regexp_extract(col("parsed_value.account.url"), r"https?://([^/]+)", 1).alias("mastodon_instance")
    ) \
    .filter(col("mastodon_instance") != "") \
    .withWatermark("event_time", "30 seconds") \
    .groupBy(
        window(col("event_time"), "1 minute"),
        col("mastodon_instance")
    ) \
    .count()

# Kafka sink parameters
output_topic = "activity2acortesig_domains"
checkpoint_location = "checkpoint_11_4_acortesig"

# Justificación del modo de salida (outputMode="append"):
# Un tema de Kafka es un log inmutable de solo adición (append-only) donde los mensajes
# publicados no pueden sobrescribirse. Con 'append' y el watermark de 30 segundos, Spark
# publica cada ventana de 1 minuto una única vez cuando cierra definitivamente, evitando
# duplicar conteos parciales ('update') o reescribir el historial ('complete').

try:
    # Write the stream to your own Kafka topic
    query = counts_df \
            .select(
                col("mastodon_instance").cast("string").alias("key"),
                to_json(struct(col("window"), col("mastodon_instance"), col("count"))).alias("value")
            ) \
            .writeStream \
            .outputMode("append") \
            .format("kafka") \
            .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
            .option("topic", output_topic) \
            .option("checkpointLocation", checkpoint_location) \
            .trigger(processingTime="15 seconds") \
            .start()

    # Debug query (already complete): print the running counts to the console in
    # update mode, so you get rows from the very first batch
    console_query = counts_df \
            .writeStream \
            .outputMode("update") \
            .format("console")\
            .option("truncate", "false")\
            .option("numRows", 100)\
            .trigger(processingTime="15 seconds")\
            .start()

    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    for q in spark.streams.active:
        q.stop()
    spark.stop()
    sc.stop()