# TARGET=local (default): everything runs against LocalStack on this machine.
#
# Every target file defines the same settings; nothing outside env/ needs to
# know which target is in use. To add a target, copy this file.

# Is LocalStack part of this target? (non-empty = yes: it's started on demand)
USES_LOCALSTACK := yes

# Custom AWS endpoint (empty = the real AWS endpoints)
AWS_ENDPOINT := $(LOCALSTACK_URL)

S3_BUCKET ?= rt-stream-bucket

# Docker flags that give a container AWS credentials. LocalStack accepts any.
AWS_CREDENTIALS_DOCKER :=

# AWS CLI: awslocal, inside the LocalStack container
AWS_CLI := docker compose -f $(ROOT)/local-run/docker-compose.yml \
	exec -T localstack awslocal --region $(AWS_REGION)

# Terraform: `default` workspace, i.e. the existing infra/terraform.tfstate
TF_WORKSPACE_NAME := default
TF_DOCKER_FLAGS   :=
TF_APPLY_FLAGS    := -auto-approve
TF_FORCE_DESTROY  := true

# Connection options for the Kinesis table in the app/sql/*.sql.tmpl jobs
define FLINK_KINESIS_AWS_OPTIONS
  'aws.endpoint'                      = '$(AWS_ENDPOINT)',
  'aws.credentials.provider'          = 'BASIC',
  'aws.credentials.basic.accesskeyid' = 'test',
  'aws.credentials.basic.secretkey'   = 'test',
endef

# Written into Flink's conf/config.yaml by `make flink-dependencies`
define FLINK_S3_CONFIG
s3:
  endpoint: $(AWS_ENDPOINT)
  path.style.access: true
  access-key: test
  secret-key: test
endef
