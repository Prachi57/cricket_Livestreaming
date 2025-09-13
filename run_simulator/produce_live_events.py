"""Kafka producer simulator for live ball-by-ball events.
NOTE: This script uses kafka-python for simulation only. The actual streaming consumers MUST be Spark Structured Streaming as per requirements.
Usage: python produce_live_events.py --broker localhost:9092 --topic live.raw_data_feed
"""
import time, json, argparse, random
from kafka import KafkaProducer

parser = argparse.ArgumentParser()
parser.add_argument('--broker', default='localhost:9092')
parser.add_argument('--topic', default='live.raw_data_feed')
args = parser.parse_args()

producer = KafkaProducer(bootstrap_servers=[args.broker], value_serializer=lambda v: json.dumps(v).encode('utf-8'))

sample_events = [
    {"match_id":1001, "over_no":1, "ball_in_over":1, "batsman_id":1, "bowler_id":3, "runs":0, "wicket":False},
    {"match_id":1001, "over_no":1, "ball_in_over":2, "batsman_id":1, "bowler_id":3, "runs":4, "wicket":False},
    {"match_id":1001, "over_no":1, "ball_in_over":3, "batsman_id":1, "bowler_id":3, "runs":6, "wicket":False}
]

while True:
    ev = random.choice(sample_events)
    ev['event_ts'] = int(time.time())
    producer.send(args.topic, ev)
    print('sent', ev)
    time.sleep(1)
