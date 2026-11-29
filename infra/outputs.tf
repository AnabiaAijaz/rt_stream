output "stream_arn" {
  value = aws_kinesis_stream.rt.arn
}

output "raw_consumer_arn" {
  value = aws_kinesis_stream_consumer.raw.arn
}

output "agg_consumer_arn" {
  value = aws_kinesis_stream_consumer.agg.arn
}

output "bucket" {
  value = aws_s3_bucket.rt.bucket
}
