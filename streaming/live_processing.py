"""Spark Structured Streaming job to process live ball-by-ball JSON events from Kafka and write processed analytics to Postgres.
Usage: spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2 live_processing.py --kafka_bootstrap kafka:9092 --topic live.raw_data_feed --jdbc_url jdbc:postgresql://postgres:5432/cricket_dw --jdbc_user postgres --jdbc_pass postgres
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, expr, sum as _sum, avg
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, BooleanType, TimestampType

spark = SparkSession.builder.appName('live_processing').getOrCreate()

import argparse
parser = argparse.ArgumentParser()
parser.add_argument('--kafka_bootstrap', required=True)
parser.add_argument('--topic', required=True)
parser.add_argument('--jdbc_url', required=True)
parser.add_argument('--jdbc_user', required=True)
parser.add_argument('--jdbc_pass', required=True)
args = parser.parse_args()

schema = StructType([
    StructField('match_id', IntegerType()),
    StructField('over_no', IntegerType()),
    StructField('ball_in_over', IntegerType()),
    StructField('batsman_id', IntegerType()),
    StructField('bowler_id', IntegerType()),
    StructField('runs', IntegerType()),
    StructField('wicket', BooleanType()),
    StructField('event_ts', TimestampType())
])

raw = spark.readStream.format('kafka') \
    .option('kafka.bootstrap.servers', args.kafka_bootstrap) \
    .option('subscribe', args.topic) \
    .option('startingOffsets', 'latest') \
    .load()

from pyspark.sql.functions import col, from_json
events = raw.select(from_json(col('value').cast('string'), schema).alias('data')).select('data.*')

# Sliding window aggregation example: runs per over (1-over tumbling window using event_ts)
runs_per_over = events.groupBy('match_id','over_no').agg(_sum('runs').alias('runs_in_over'))

# Example: compute simple player strike rate in-stream (runs *100 / balls faced). We'll aggregate by batsman across window of last 10 overs as demo.
balls = events.groupBy('match_id','batsman_id').agg(expr('count(*) as balls_faced'), expr('sum(runs) as runs_scored'))
player_stats = balls.select('match_id','batsman_id','balls_faced','runs_scored', expr('runs_scored*100.0/balls_faced as strike_rate'))

def foreach_batch(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return
    batch_df.write.format('jdbc') \
        .option('url', args.jdbc_url) \
        .option('dbtable', 'fact_ball_events') \
        .option('user', args.jdbc_user) \
        .option('password', args.jdbc_pass) \
        .mode('append') \
        .save()

# write raw events to fact table
query = events.writeStream.foreachBatch(foreach_batch).start()
query.awaitTermination()
