output "stream_arn" {
  value = aws_kinesis_stream.rt.arn
}

output "kms_key_arn" {
  value = aws_kms_key.rt.arn
}
