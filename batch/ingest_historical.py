"""Spark batch job (PySpark) to ingest historical data, cleanse, transform to star schema and write to DW.
Usage: spark-submit --master local[2] ingest_historical.py --input_dir sample_data --jdbc_url jdbc:postgresql://localhost:5432/cricket_dw --jdbc_user postgres --jdbc_pass postgres
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import trim

spark = SparkSession.builder.appName('ingest_historical').getOrCreate()

import argparse
parser = argparse.ArgumentParser()
parser.add_argument('--input_dir', required=True)
parser.add_argument('--jdbc_url', required=True)
parser.add_argument('--jdbc_user', required=True)
parser.add_argument('--jdbc_pass', required=True)
args = parser.parse_args()

players = spark.read.option('header',True).csv(args.input_dir + '/players.csv')
matches = spark.read.option('header',True).csv(args.input_dir + '/matches.csv')

# basic cleansing
players = players.select([trim(c).alias(c) for c in players.columns])

# cast types
players = players.withColumn('player_id', players['player_id'].cast('int'))

# write to Postgres dim_players as initial load (SCD Type 2 initial snapshot)
players = players.withColumn('effective_from', spark.sql("select current_timestamp() as ts").collect()[0][0])
players = players.withColumn('effective_to', None).withColumn('is_current', True)

players.select('player_id','name','country','role','batting_style','bowling_style','effective_from','effective_to','is_current') \
    .write.format('jdbc') \
    .option('url', args.jdbc_url) \
    .option('dbtable', 'dim_players') \
    .option('user', args.jdbc_user) \
    .option('password', args.jdbc_pass) \
    .mode('append') \
    .save()

spark.stop()
