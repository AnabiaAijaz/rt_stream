# Set by infra/Makefile (TF_VAR_*) from common.mk and env/<target>.mk, so
# there are no defaults here

variable "aws_region" {
  type = string
}

variable "endpoint" {
  description = "Custom AWS endpoint, e.g. LocalStack's. Empty for real AWS."
  type        = string
}

variable "force_destroy" {
  description = "Let `destroy` delete the S3 bucket even if it holds objects."
  type        = bool
}

variable "stream_name" {
  type = string
}

variable "raw_consumer_name" {
  description = "EFO consumer of the raw Flink job (records to S3 as-is)."
  type        = string
}

variable "agg_consumer_name" {
  description = "EFO consumer of the aggregation Flink job."
  type        = string
}

variable "shard_count" {
  type = number
}

variable "s3_bucket" {
  type = string
}
