# With var.endpoint set (TARGET=local) the provider talks to LocalStack using
# fake credentials; left empty (TARGET=aws) it uses the real AWS endpoints and
# the normal credentials chain (AWS_PROFILE, env vars, ...).
locals {
  custom_endpoint = var.endpoint != ""
}

provider "aws" {
  region     = var.aws_region
  access_key = local.custom_endpoint ? "test" : null
  secret_key = local.custom_endpoint ? "test" : null

  skip_credentials_validation = local.custom_endpoint
  skip_requesting_account_id  = local.custom_endpoint
  skip_metadata_api_check     = local.custom_endpoint
  s3_use_path_style           = local.custom_endpoint

  dynamic "endpoints" {
    for_each = local.custom_endpoint ? [var.endpoint] : []
    content {
      kinesis = endpoints.value
      kms     = endpoints.value
      s3      = endpoints.value
      sts     = endpoints.value
    }
  }
}
