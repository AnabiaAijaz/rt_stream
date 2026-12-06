# One customer-managed key encrypts both the stream and the bucket's objects
resource "aws_kms_key" "rt" {
  description             = "${var.stream_name}: Kinesis stream and S3 bucket encryption"
  enable_key_rotation     = true
  deletion_window_in_days = 7
}

resource "aws_kms_alias" "rt" {
  name          = "alias/${var.stream_name}"
  target_key_id = aws_kms_key.rt.key_id
}

resource "aws_kinesis_stream" "rt" {
  name             = var.stream_name
  shard_count      = var.shard_count
  retention_period = 24
  encryption_type  = "KMS"
  kms_key_id       = aws_kms_key.rt.arn
}

resource "aws_s3_bucket" "rt" {
  bucket        = var.s3_bucket
  force_destroy = var.force_destroy
}

# Default encryption for every object written to the bucket (the jobs' Paimon
# tables and checkpoints); the bucket key cuts the number of KMS requests
resource "aws_s3_bucket_server_side_encryption_configuration" "rt" {
  bucket = aws_s3_bucket.rt.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.rt.arn
    }
    bucket_key_enabled = true
  }
}

# Keeps overwritten and deleted objects as noncurrent versions, so they can be
# restored
resource "aws_s3_bucket_versioning" "rt" {
  bucket = aws_s3_bucket.rt.id

  versioning_configuration {
    status = "Enabled"
  }
}

# Flink deletes old checkpoints and Paimon deletes files it compacts or expires,
# so noncurrent versions pile up quickly: they're kept for a week, then removed,
# along with delete markers left with no versions behind them
resource "aws_s3_bucket_lifecycle_configuration" "rt" {
  bucket = aws_s3_bucket.rt.id

  # Versioning must be enabled before noncurrent-version rules apply
  depends_on = [aws_s3_bucket_versioning.rt]

  rule {
    id     = "expire-noncurrent-versions"
    status = "Enabled"

    filter {}

    noncurrent_version_expiration {
      noncurrent_days = 7
    }

    expiration {
      expired_object_delete_marker = true
    }
  }
}
