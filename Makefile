# rt-stream: local Kinesis + S3 (LocalStack), Terraform infra and a Flink SQL app.
#
# Each folder owns its own Makefile and can be used directly:
#   local-run/  LocalStack           (make -C local-run help)
#   infra/      Terraform            (make -C infra help)
#   app/        Flink setup          (make -C app help)
# This file keeps the familiar target names and wires up the dependencies
# between folders (e.g. Terraform needs LocalStack running).
#
# TARGET picks where it all runs (settings in env/): `local` (LocalStack, the
# default) or `aws` (a real account), e.g. `make tf-plan TARGET=aws S3_BUCKET=...`.

include common.mk

# Start LocalStack first only when the target runs on it
LOCALSTACK := $(if $(USES_LOCALSTACK),localstack-up)

##@ LocalStack (local-run/)

.PHONY: localstack-up s3 kinesis-efo kinesis-put down

localstack-up: ## Start LocalStack (Kinesis + S3) and wait until it's healthy
	$(MAKE) -C local-run up

s3: ## Create the S3 bucket (Terraform also creates it)
	$(MAKE) -C local-run s3

kinesis-efo: tf-apply ## Create the Kinesis stream and its EFO consumer (via Terraform)

kinesis-put: ## Put N random records (N=10), or one record with DATA='{...}'
	$(MAKE) -C local-run put

down: ## Stop and remove all LocalStack containers
	$(MAKE) -C local-run down

##@ Terraform (infra/)

.PHONY: tf-init tf-plan tf-apply tf-destroy tf

tf-init: ## terraform init
	$(MAKE) -C infra init

tf-plan: $(LOCALSTACK) ## terraform plan
	$(MAKE) -C infra plan

tf-apply: $(LOCALSTACK) ## terraform apply
	$(MAKE) -C infra apply

tf-destroy: $(LOCALSTACK) ## terraform destroy
	$(MAKE) -C infra destroy

tf: ## Run any terraform command: make tf ARGS="state list"
	$(MAKE) -C infra tf

##@ Flink (app/; restart Flink after adding jars or config)

.PHONY: flink-download flink-s3 flink-parquet flink-kinesis-connector flink-sql flink-run

flink-download: ## Download and extract Flink (checksum verified)
	$(MAKE) -C app flink-download

flink-s3: ## Enable the S3 filesystem plugin and set its s3: config for TARGET
	$(MAKE) -C app flink-s3

flink-parquet: ## Install the Parquet SQL format and its Hadoop client
	$(MAKE) -C app flink-parquet

flink-kinesis-connector: ## Build the Kinesis SQL connector from source
	$(MAKE) -C app flink-kinesis-connector

flink-sql: ## Write app/build/streaming_app.sql for TARGET (stream ARN from Terraform)
	$(MAKE) -C app flink-sql STREAM_ARN="$$($(MAKE) -s -C infra output NAME=stream_arn)"

flink-run: flink-sql ## Submit the app to the running Flink cluster
	$(MAKE) -C app flink-run
