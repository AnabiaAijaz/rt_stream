# TARGET=aws: a real AWS account. Same settings as env/local.mk.
#
# Credentials are taken from your shell, never stored here: AWS_PROFILE (with
# ~/.aws config/credentials files), or AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY
# and AWS_SESSION_TOKEN. The Flink containers only get the AWS_ACCESS_KEY_ID,
# AWS_SECRET_ACCESS_KEY and AWS_SESSION_TOKEN variables, so start Flink from a
# shell that has them, e.g. after
#   eval "$(aws configure export-credentials --format env)"
#
# Real resources cost money while they exist (Kinesis and EFO bill per
# shard-hour, even when idle): `make tf-destroy TARGET=aws` when done.

USES_LOCALSTACK :=

AWS_ENDPOINT :=
FLINK_AWS_ENDPOINT :=

# Bucket names are global across all AWS accounts, so there is no safe default
S3_BUCKET ?= $(error TARGET=aws needs S3_BUCKET=<a globally unique bucket name>)

# Passes credentials from your shell into containers (`-e VAR` with no value
# copies VAR only if it is set). ~/.aws is mounted read-only when it exists.
AWS_CREDENTIALS_DOCKER := \
	-e AWS_PROFILE -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN \
	$(if $(wildcard $(HOME)/.aws),-v $(HOME)/.aws:/aws:ro \
		-e AWS_CONFIG_FILE=/aws/config -e AWS_SHARED_CREDENTIALS_FILE=/aws/credentials)

# CLI v2 reads blobs (record Data) as base64 by default; raw matches awslocal (v1)
AWS_CLI_IMAGE ?= amazon/aws-cli:2.31.0
AWS_CLI := $(DOCKER_RUN) -i -e HOME=/tmp $(AWS_CREDENTIALS_DOCKER) $(AWS_CLI_IMAGE) \
	--region $(AWS_REGION) --cli-binary-format raw-in-base64-out

# Terraform: its own workspace (state in infra/terraform.tfstate.d/aws/), asks
# before applying or destroying (hence the interactive container), and won't
# delete a bucket that still holds data.
TF_WORKSPACE_NAME := aws
TF_DOCKER_FLAGS   := -i $(shell [ -t 0 ] && echo -t)
TF_APPLY_FLAGS    :=
TF_FORCE_DESTROY  := false

# AUTO = the AWS SDK's default credentials chain (env vars, profile, IAM role)
define FLINK_KINESIS_AWS_OPTIONS
  'aws.credentials.provider' = 'AUTO',
endef

# No s3.* settings: the S3 filesystem uses the real endpoint and the default
# credentials chain (env vars or IAM role)
FLINK_S3_PROPERTIES :=
