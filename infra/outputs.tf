output "stream_arn" {
  value = aws_kinesis_stream.rt.arn
}

output "consumer_arn" {
  value = aws_kinesis_stream_consumer.efo.arn
}

output "bucket" {
  value = aws_s3_bucket.rt.bucket
}
