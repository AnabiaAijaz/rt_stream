"""Export Paimon tables, as of their latest snapshot, to one Parquet file each,
for DuckDB to query (make read-s3). A primary-key table comes out merged, one
row per key, as its merge engine leaves it.

Reads the warehouse with the AWS credentials and region in the environment,
and AWS_ENDPOINT_URL if set (LocalStack). A table that doesn't exist yet
(its job hasn't committed anything) gets no file.

Usage: python3 export_paimon.py WAREHOUSE DATABASE OUT_DIR TABLE...
  e.g. export_paimon.py s3://bucket/paimon rt_stream /data page_views
       writes /data/page_views.parquet from rt_stream.page_views
"""
import os
import sys

import pyarrow.parquet as pq
from pypaimon import CatalogFactory


def main(warehouse, database, out_dir, *tables):
    options = {"warehouse": warehouse, "s3.region": os.environ["AWS_REGION"]}
    endpoint = os.environ.get("AWS_ENDPOINT_URL")
    if endpoint:
        options.update({"s3.endpoint": endpoint, "s3.path.style.access": "true"})
    catalog = CatalogFactory.create(options)

    for name in tables:
        out = os.path.join(out_dir, f"{name}.parquet")
        try:
            table = catalog.get_table(f"{database}.{name}")
        except Exception as e:  # pypaimon has no common "not found" error
            print(f"{warehouse}/{database}.db/{name}: not readable yet ({e})", file=sys.stderr)
            if os.path.exists(out):
                os.remove(out)
            continue
        read = table.new_read_builder()
        rows = read.new_read().to_arrow(read.new_scan().plan().splits())
        pq.write_table(rows, out + ".tmp")
        os.replace(out + ".tmp", out)
        print(f"{warehouse}/{database}.db/{name}: {rows.num_rows} row(s)")


if __name__ == "__main__":
    if len(sys.argv) < 5:
        sys.exit(__doc__)
    main(*sys.argv[1:])
