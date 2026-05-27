from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from opensearchpy import OpenSearch

# CREATE SPARK SESSION
spark = SparkSession.builder \
    .appName("FraudDetection") \
    .getOrCreate()

# DEFINE SCHEMA FOR KAFKA JSON DATA
schema = StructType([
    StructField("transaction_id", IntegerType()),
    StructField("user_id", IntegerType()),
    StructField("amount", DoubleType()),
    StructField("merchant", StringType()),
    StructField("location", StringType()),
    StructField("device", StringType()),
    StructField("timestamp", StringType())
])

# READ STREAM FROM KAFKA
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "transactions") \
    .load()

# CONVERT KAFKA VALUE TO STRING
json_df = df.selectExpr("CAST(value AS STRING)")

# PARSE JSON
parsed_df = json_df.select(
    from_json(col("value"), schema).alias("data")
).select("data.*")

# SIMPLE FRAUD DETECTION LOGIC
fraud_df = parsed_df.withColumn(
    "fraud_flag",
    when(col("amount") > 5000, "HIGH_RISK")
    .otherwise("NORMAL")
)

# FUNCTION TO WRITE EACH ROW TO OPENSEARCH
def write_to_opensearch(row):

    # CREATE CLIENT INSIDE FUNCTION
    client = OpenSearch(
        hosts=[{'host': 'localhost', 'port': 9200}],
        http_auth=('admin', 'getIt@26!'),
        use_ssl=True,
        verify_certs=False
    )

    document = row.asDict()

    client.index(
        index="fraud_transactions",
        body=document
    )

# WRITE STREAM TO OPENSEARCH
query = fraud_df.writeStream \
    .foreach(write_to_opensearch) \
    .start()

# KEEP STREAM RUNNING
query.awaitTermination()