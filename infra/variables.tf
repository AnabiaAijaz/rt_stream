variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "localstack_endpoint" {
  type    = string
  default = "http://localhost:4566"
}

variable "stream_name" {
  type    = string
  default = "rt-stream"
}

variable "consumer_name" {
  type    = string
  default = "rt-stream-efo"
}

variable "shard_count" {
  type    = number
  default = 1
}

variable "s3_bucket" {
  type    = string
  default = "rt-stream-bucket"
}
