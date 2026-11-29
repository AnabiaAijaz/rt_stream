variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "endpoint" {
  description = "Custom AWS endpoint, e.g. LocalStack's. Empty for real AWS."
  type        = string
  default     = ""
}

variable "force_destroy" {
  description = "Let `destroy` delete the S3 bucket even if it holds objects."
  type        = bool
  default     = false
}

variable "stream_name" {
  type    = string
  default = "rt-stream"
}

variable "raw_consumer_name" {
  description = "EFO consumer of the raw Flink job (records to S3 as-is)."
  type        = string
  default     = "rt-stream-efo-raw"
}

variable "agg_consumer_name" {
  description = "EFO consumer of the aggregation Flink job."
  type        = string
  default     = "rt-stream-efo-agg"
}

variable "shard_count" {
  type    = number
  default = 1
}

variable "s3_bucket" {
  type    = string
  default = "rt-stream-bucket"
}
