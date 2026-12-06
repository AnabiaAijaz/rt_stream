# TARGET=local (default): everything runs against LocalStack on this machine.
#
# Every target file defines the same settings; nothing outside env/ needs to
# know which target is in use. To add a target, copy this file.

# Is LocalStack part of this target? (non-empty = yes: it's started on demand)
USES_LOCALSTACK := yes

# Custom AWS endpoint (empty = the real AWS endpoints)
AWS_ENDPOINT := $(LOCALSTACK_URL)

# The same, as the Flink containers reach it: over HTTPS, at the name
# LocalStack's certificate is for, an alias of LocalStack on their shared compose
# network (local-run/docker-compose.yml). The bucket is encrypted with SSE-KMS,
# and the S3 filesystem's AWS SDK refuses SSE-KMS requests (the copy behind each
# rename, e.g. Paimon's schema and snapshot files) over plain HTTP.
FLINK_AWS_ENDPOINT := https://localhost.localstack.cloud:4566

S3_BUCKET ?= rt-stream-bucket

# Docker flags that point a container's AWS SDK or CLI at LocalStack (on the
# host network), with the dummy credentials it accepts
AWS_CREDENTIALS_DOCKER := -e AWS_ENDPOINT_URL=$(AWS_ENDPOINT) \
	-e AWS_ACCESS_KEY_ID=test -e AWS_SECRET_ACCESS_KEY=test

# Terraform: `default` workspace, i.e. the existing infra/terraform.tfstate
TF_WORKSPACE_NAME := default
TF_DOCKER_FLAGS   :=
TF_APPLY_FLAGS    := -auto-approve
TF_FORCE_DESTROY  := true

# Connection options for the Kinesis table in the app/sql/*.sql.tmpl jobs
define FLINK_KINESIS_AWS_OPTIONS
  'aws.endpoint'                      = '$(FLINK_AWS_ENDPOINT)',
  'aws.credentials.provider'          = 'BASIC',
  'aws.credentials.basic.accesskeyid' = 'test',
  'aws.credentials.basic.secretkey'   = 'test',
endef

# Flink config for the S3 filesystem, given to the Flink containers in
# FLINK_PROPERTIES: one flat `key: value` per line, no spaces within values
define FLINK_S3_PROPERTIES
s3.endpoint: $(FLINK_AWS_ENDPOINT)
s3.path.style.access: true
s3.access-key: test
s3.secret-key: test
endef
