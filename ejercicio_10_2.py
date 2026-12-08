import findspark
findspark.init()

from pyspark import SparkContext
from pyspark.streaming import StreamingContext
import json

# Initialize SparkContext and StreamingContext with a 5-second batch 
WINDOW_DURATION = 60  # Window duration in seconds
SLIDE_DURATION = 5    # Slide interval in seconds
TOP_N = 10           # Number of trending hashtags
app_name = f"ejercicio_10_2" # Name of your application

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

# Count hashtags over a 60-second window that slides every 5 seconds
hashtagCounts = kafkaStream\
    .map(lambda x: json.loads(x.strip()))\
    .filter(lambda toot: toot.get("reblog") is None and "tags" in toot)\
    .flatMap(lambda toot: [tag["name"].lower() for tag in (toot.get("tags") or []) if isinstance(tag, dict) and tag.get("name")])\
    .map(lambda tag: (tag, 1))\
    .reduceByKeyAndWindow(
        lambda a, b: a + b,
        lambda a, b: a - b,
        WINDOW_DURATION,
        SLIDE_DURATION,
        filterFunc=lambda x: x[1] > 0
    )\
    .transform(lambda rdd: rdd.sortBy(lambda x: x[1], ascending=False))

# Print the 10 trending hashtags of the last minute
hashtagCounts.pprint(TOP_N)

# Start the computation
try:
    ssc.start()
    ssc.awaitTermination()
except KeyboardInterrupt:
    ssc.stop()
    sc.stop()