import findspark
findspark.init()

from pyspark import SparkContext
from pyspark.streaming import StreamingContext
from urllib.parse import urlparse
import json

# Initialize SparkContext and StreamingContext with a 5-second batch interval
app_name = "activity2_10_3_dsolanol"  # Name of your application

# Create the SparkContext
try:
    sc = SparkContext("local[*]", appName=app_name)
except ValueError:
    sc.stop()
    sc = SparkContext("local[*]", appName=app_name)
sc.setLogLevel("ERROR")

# Create the StreamingContext
batch_interval = 5  # Batch interval in seconds
ssc = StreamingContext(sc, batch_interval)
ssc.checkpoint("checkpoint")  # Necessary for stateful and windowed operations

# Define stream parameters
socket_host = "localhost"  # or IP / localhost
socket_port = 9999

kafkaStream = ssc.socketTextStream(socket_host, socket_port)

# Instance (domain) where the author of the toot has the account
def instance(toot):
    account = toot.get("account")
    if not isinstance(account, dict):
        return None
    url = account.get("url")
    if not isinstance(url, str) or not url:
        return None
    domain = urlparse(url).netloc
    return domain if domain else None

# Update the state of each instance with the values of the new batch
def updateFunction(newValues, runningState):
    prev_count, prev_chars = runningState or (0, 0)
    batch_count = sum(v[0] for v in newValues)
    batch_chars = sum(v[1] for v in newValues)
    return (prev_count + batch_count, prev_chars + batch_chars)

instanceStats = kafkaStream\
    .map(lambda x: json.loads(x.strip()))\
    .filter(lambda toot: toot.get("reblog") is None)\
    .map(lambda toot: (
        instance(toot),
        (1, len(toot["content"]) if isinstance(toot.get("content"), str) else 0),
    ))\
    .filter(lambda kv: kv[0] is not None)\
    .updateStateByKey(updateFunction)\
    .map(lambda kv: (kv[0], kv[1][0], round(kv[1][1] / kv[1][0], 1)))\
    .transform(lambda rdd: rdd.sortBy(lambda x: x[1], ascending=False))

# Print the cumulative ranking: (instance, num_toots, avg_len_content)
instanceStats.pprint(10)

# Start the computation
try:
    ssc.start()
    ssc.awaitTermination()
except KeyboardInterrupt:
    ssc.stop()
    sc.stop()