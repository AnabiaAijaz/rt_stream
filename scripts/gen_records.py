"""Emit Kinesis put-records requests (one JSON document per line, <=500 records each)
containing N random page-view events.

Usage: python3 gen_records.py N STREAM_NAME
"""
import json
import random
import sys
import time

BATCH = 500  # PutRecords limit
POSTCODES = ["SW19", "E1", "N1", "W1A", "SE10", "NW3", "EC2A", "M1", "B1", "LS1"]
PAGES = ["index.html", "about.html", "products.html", "cart.html", "checkout.html",
         "contact.html", "blog/post-1.html", "blog/post-2.html"]


def event() -> dict:
    return {
        "user_id": random.randint(1000, 9999),
        "postcode": random.choice(POSTCODES),
        "webpage": f"www.website.com/{random.choice(PAGES)}",
        "timestamp": int(time.time()) - random.randint(0, 3600),
    }


def main() -> None:
    n, stream = int(sys.argv[1]), sys.argv[2]
    for start in range(0, n, BATCH):
        records = []
        for _ in range(min(BATCH, n - start)):
            e = event()
            records.append({"Data": json.dumps(e), "PartitionKey": str(e["user_id"])})
        print(json.dumps({"StreamName": stream, "Records": records}))


if __name__ == "__main__":
    main()
