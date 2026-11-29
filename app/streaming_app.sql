
SET 'sql-client.execution.result-mode' = 'tableau';

-- The filesystem sink only finalises files on checkpoints
SET 'execution.checkpointing.interval' = '30s';

-- Window boundaries and dt partitions are computed in UTC
SET 'table.local-time-zone' = 'UTC';

CREATE TEMPORARY TABLE page_views (
  user_id     BIGINT,
  postcode    STRING,
  webpage     STRING,
  `timestamp` BIGINT,                                -- epoch seconds
  event_time  AS TO_TIMESTAMP_LTZ(`timestamp`, 0),
  -- Events may arrive up to 1h out of order (see scripts/gen_records.py); later ones
  -- are dropped by the aggregation. Lower this for fresher windows, at the cost of loss.
  WATERMARK FOR event_time AS event_time - INTERVAL '1' HOUR
) WITH (
  'connector'    = 'kinesis',
  'stream.arn'   = 'arn:aws:kinesis:us-east-1:000000000000:stream/rt-stream',
  'aws.region'   = 'us-east-1',

  -- LocalStack
  'aws.endpoint' = 'http://localhost:4566',
  'aws.credentials.provider'          = 'BASIC',
  'aws.credentials.basic.accesskeyid' = 'test',
  'aws.credentials.basic.secretkey'   = 'test',

  'source.init.position'     = 'TRIM_HORIZON',
  'source.reader.type'       = 'EFO',
  'source.efo.consumer.name' = 'rt-stream-efo',
  'source.efo.lifecycle'     = 'SELF_MANAGED',

  'format'                   = 'json',
  'json.ignore-parse-errors' = 'true'
);

-- S3 sink, partitioned by the date each record is processed (dt=YYYY-MM-DD).
-- Needs the flink-s3-fs-hadoop plugin + LocalStack s3.* settings (`make flink-s3`)
-- and the Parquet format jars (`make flink-parquet`)
CREATE TEMPORARY TABLE page_views_s3 (
  user_id     BIGINT,
  postcode    STRING,
  webpage     STRING,
  `timestamp` BIGINT,
  event_time  TIMESTAMP_LTZ(3),
  dt          STRING
) PARTITIONED BY (dt) WITH (
  'connector' = 'filesystem',
  'path'      = 's3a://rt-stream-bucket/page_views',
  'format'    = 'parquet',
  'parquet.compression' = 'SNAPPY',

  -- Parquet is a bulk format: files also roll on every checkpoint
  'sink.rolling-policy.rollover-interval' = '1 min',
  'sink.rolling-policy.check-interval'    = '30 s',

  'sink.partition-commit.trigger'     = 'process-time',
  'sink.partition-commit.delay'       = '0 s',
  'sink.partition-commit.policy.kind' = 'success-file'
);

-- Page views per postcode per 1-minute event-time window
CREATE TEMPORARY TABLE page_views_agg_s3 (
  postcode     STRING,
  window_start TIMESTAMP(3),
  window_end   TIMESTAMP(3),
  pageviews    BIGINT,
  dt           STRING
) PARTITIONED BY (dt) WITH (
  'connector' = 'filesystem',
  'path'      = 's3a://rt-stream-bucket/page_views_agg',
  'format'    = 'parquet',
  'parquet.compression' = 'SNAPPY',

  'sink.rolling-policy.rollover-interval' = '1 min',
  'sink.rolling-policy.check-interval'    = '30 s',

  'sink.partition-commit.trigger'     = 'process-time',
  'sink.partition-commit.delay'       = '0 s',
  'sink.partition-commit.policy.kind' = 'success-file'
);

-- One job for both sinks: the Kinesis source is read once (an EFO consumer
-- allows only one subscription per shard, so two jobs would fight over it)
EXECUTE STATEMENT SET
BEGIN

INSERT INTO page_views_s3
SELECT
  user_id,
  postcode,
  webpage,
  `timestamp`,
  event_time,
  DATE_FORMAT(CURRENT_TIMESTAMP, 'yyyy-MM-dd') AS dt
FROM page_views;

INSERT INTO page_views_agg_s3
SELECT
  postcode,
  window_start,
  window_end,
  COUNT(*) AS pageviews,
  DATE_FORMAT(CURRENT_TIMESTAMP, 'yyyy-MM-dd') AS dt
FROM TABLE(
  TUMBLE(TABLE page_views, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)
)
GROUP BY postcode, window_start, window_end;

END;
