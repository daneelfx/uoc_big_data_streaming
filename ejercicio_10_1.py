import findspark
findspark.init()

from pyspark import SparkContext
from pyspark.streaming import StreamingContext
import json

# Initialize SparkContext and StreamingContext with a 5-second batch interval
app_name = f"ejercicio_10_1"  # Name of your application

# Create the SparkContext
try:
    sc = SparkContext("local[*]", appName = app_name)
except ValueError:
    sc.stop()
    sc = SparkContext("local[*]", appName = app_name)
sc.setLogLevel("ERROR")

# Create the StreamingContext
batch_interval = 5  # Batch interval in seconds
ssc = StreamingContext(sc, batch_interval)
ssc.checkpoint("checkpoint")  # Necessary for stateful and windowed operations

# Define stream parameters
socket_host = "localhost"  # or IP / localhost
socket_port = 9999

kafkaStream = ssc.socketTextStream(socket_host, socket_port)

# Classify each original toot as written by a bot or by a human and count them
tootCounts = kafkaStream\
    .map(lambda x: json.loads(x.strip()))\
    .filter(lambda toot: toot.get("reblog") is None and isinstance(toot.get("account"), dict))\
    .map(lambda toot: ("bot" if toot["account"].get("bot", False) else "humano", 1))\
    .reduceByKey(lambda a, b: a + b)

# Print the counts of the batch
tootCounts.pprint()

# Start the computation
try:
    ssc.start()
    ssc.awaitTermination()
except KeyboardInterrupt:
    ssc.stop()
    sc.stop()