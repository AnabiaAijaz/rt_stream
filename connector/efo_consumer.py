"""Kinesis connector that reads via Enhanced Fan-Out (SubscribeToShard)."""
import os
import threading
import time

import boto3

STREAM_NAME = os.environ["STREAM_NAME"]
CONSUMER_NAME = os.environ["CONSUMER_NAME"]
STARTING_POSITION = os.environ.get("STARTING_POSITION", "TRIM_HORIZON")

kinesis = boto3.client("kinesis", region_name=os.environ.get("AWS_REGION", "us-east-1"))


def get_or_register_consumer(stream_arn: str) -> str:
    try:
        desc = kinesis.describe_stream_consumer(
            StreamARN=stream_arn, ConsumerName=CONSUMER_NAME
        )["ConsumerDescription"]
    except kinesis.exceptions.ResourceNotFoundException:
        desc = kinesis.register_stream_consumer(
            StreamARN=stream_arn, ConsumerName=CONSUMER_NAME
        )["Consumer"]
    arn = desc["ConsumerARN"]
    while desc["ConsumerStatus"] != "ACTIVE":
        time.sleep(1)
        desc = kinesis.describe_stream_consumer(ConsumerARN=arn)["ConsumerDescription"]
    return arn


def consume_shard(consumer_arn: str, shard_id: str) -> None:
    position = {"Type": STARTING_POSITION}
    while True:
        # Each subscription lasts at most 5 minutes; resubscribe from the last
        # sequence number seen so no records are skipped.
        resp = kinesis.subscribe_to_shard(
            ConsumerARN=consumer_arn, ShardId=shard_id, StartingPosition=position
        )
        for event in resp["EventStream"]:
            evt = event.get("SubscribeToShardEvent")
            if not evt:
                continue
            for rec in evt["Records"]:
                print(
                    f"[{shard_id}] seq={rec['SequenceNumber']} "
                    f"key={rec['PartitionKey']} data={rec['Data'].decode(errors='replace')}",
                    flush=True,
                )
            position = {
                "Type": "AFTER_SEQUENCE_NUMBER",
                "SequenceNumber": evt["ContinuationSequenceNumber"],
            }


def main() -> None:
    stream_arn = kinesis.describe_stream_summary(StreamName=STREAM_NAME)[
        "StreamDescriptionSummary"
    ]["StreamARN"]
    consumer_arn = get_or_register_consumer(stream_arn)
    shards = [s["ShardId"] for s in kinesis.list_shards(StreamName=STREAM_NAME)["Shards"]]
    print(f"EFO consumer {consumer_arn} subscribing to {len(shards)} shard(s)", flush=True)

    threads = [
        threading.Thread(target=consume_shard, args=(consumer_arn, s), daemon=True)
        for s in shards
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


if __name__ == "__main__":
    main()
