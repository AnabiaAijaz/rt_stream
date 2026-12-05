resource "aws_kinesis_stream" "rt" {
  name             = var.stream_name
  shard_count      = var.shard_count
  retention_period = 24
}

resource "aws_s3_bucket" "rt" {
  bucket        = var.s3_bucket
  force_destroy = var.force_destroy
}
