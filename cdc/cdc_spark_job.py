"""Spark Structured Streaming job to consume Debezium CDC events from Kafka and perform SCD Type 2 upserts into dim_players.
Usage: spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2 cdc_spark_job.py --kafka_bootstrap kafka:9092 --topic mysql.cricket_raw.players --jdbc_url jdbc:postgresql://postgres:5432/cricket_dw --jdbc_user postgres --jdbc_pass postgres
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

spark = SparkSession.builder.appName('cdc_players').getOrCreate()

import argparse
parser = argparse.ArgumentParser()
parser.add_argument('--kafka_bootstrap', required=True)
parser.add_argument('--topic', required=True)
parser.add_argument('--jdbc_url', required=True)
parser.add_argument('--jdbc_user', required=True)
parser.add_argument('--jdbc_pass', required=True)
args = parser.parse_args()

# Debezium payload typically contains 'payload' -> 'after' for inserts/updates
raw = spark.readStream.format('kafka') \
    .option('kafka.bootstrap.servers', args.kafka_bootstrap) \
    .option('subscribe', args.topic) \
    .option('startingOffsets', 'earliest') \
    .load()

# assume value is JSON string
schema = StructType([StructField('payload', StringType(), True)])
# parse via manual JSON handling
from pyspark.sql.functions import expr, to_json
df = raw.selectExpr('CAST(value AS STRING) as json_str')

# Very simplified parsing: extract `after` object using get_json_object
from pyspark.sql.functions import get_json_object
after = df.select(get_json_object('json_str', '$.payload.after') .alias('after'))

# Convert the JSON string 'after' to columns
player_json = spark.read.json(after.rdd.map(lambda r: r.after) )

#player_json.show()

# Merge/upsert logic (SCD Type 2) -- simplified approach: append new record with effective_from and set previous is_current=False
# In production use MERGE (Delta/Hudi/Iceberg) or JDBC upsert patterns

def foreach_batch(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return
    # set effective_from
    batch_df = batch_df.withColumn('effective_from', current_timestamp()).withColumn('effective_to', None).withColumn('is_current', expr('true'))
    # basic append to dim_players (note: illustrational)
    batch_df.select('player_id','name','country','role','batting_style','bowling_style','effective_from','effective_to','is_current') \
        .write.format('jdbc') \
        .option('url', args.jdbc_url) \
        .option('dbtable', 'dim_players') \
        .option('user', args.jdbc_user) \
        .option('password', args.jdbc_pass) \
        .mode('append') \
        .save()

query = player_json.writeStream.foreachBatch(foreach_batch).start()
query.awaitTermination()
