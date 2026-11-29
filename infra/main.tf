resource "aws_kinesis_stream" "rt" {
  name             = var.stream_name
  shard_count      = var.shard_count
  retention_period = 24
}

# One EFO consumer per Flink job: each gets its own 2 MB/s per shard and its
# own SubscribeToShard sessions, so the jobs read independently.
resource "aws_kinesis_stream_consumer" "raw" {
  name       = var.raw_consumer_name
  stream_arn = aws_kinesis_stream.rt.arn
}

resource "aws_kinesis_stream_consumer" "agg" {
  name       = var.agg_consumer_name
  stream_arn = aws_kinesis_stream.rt.arn
}

resource "aws_s3_bucket" "rt" {
  bucket        = var.s3_bucket
  force_destroy = var.force_destroy
}
