# AWS provider pointed at LocalStack. Remove the endpoints block, the skip_*
# flags and the fake credentials to target real AWS.
provider "aws" {
  region     = var.aws_region
  access_key = "test"
  secret_key = "test"

  skip_credentials_validation = true
  skip_requesting_account_id  = true
  skip_metadata_api_check     = true
  s3_use_path_style           = true

  endpoints {
    kinesis = var.localstack_endpoint
    s3      = var.localstack_endpoint
    sts     = var.localstack_endpoint
  }
}
