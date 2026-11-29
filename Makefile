# rt-stream: local Kinesis + S3 (LocalStack), Terraform infra and two Flink SQL
# jobs (raw records and per-postcode aggregates), each with its own EFO consumer.
#
# Each folder owns its own Makefile and can be used directly:
#   local-run/  LocalStack           (make -C local-run help)
#   infra/      Terraform            (make -C infra help)
#   app/        Flink setup          (make -C app help)
#   tests/      Integration tests    (make -C tests help)
# This file keeps the familiar target names and wires up the dependencies
# between folders (e.g. Terraform needs LocalStack running).
#
# TARGET picks where it all runs (settings in env/): `local` (LocalStack, the
# default) or `aws` (a real account), e.g. `make tf-plan TARGET=aws S3_BUCKET=...`.

include common.mk

# Start LocalStack first only when the target runs on it
LOCALSTACK := $(if $(USES_LOCALSTACK),localstack-up)

##@ LocalStack (local-run/)

.PHONY: localstack-up s3 kinesis-efo generate-data read-s3 localstack-down

localstack-up: ## Start LocalStack (Kinesis + S3) and wait until it's healthy
	$(MAKE) -C local-run up

s3: ## Create the S3 bucket (Terraform also creates it)
	$(MAKE) -C local-run s3

kinesis-efo: tf-apply ## Create the Kinesis stream and its EFO consumers (via Terraform)

generate-data: ## Put N records (up to MAX_DELAY=60 s old) every INTERVAL s (N=10, INTERVAL=5) until Ctrl-C, or ROUNDS times
	$(MAKE) -C local-run generate

read-s3: ## Show the jobs' S3 output: latest LIMIT=10 rows of TABLE=page_views|page_views_agg (default both), or SQL='...'
	$(MAKE) -C local-run read-s3

localstack-down: ## Stop and remove all LocalStack containers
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

##@ Flink (app/)

.PHONY: flink-dependencies flink-sql flink-run flink-run-raw flink-run-agg \
	flink-start flink-stop flink-restart flink-clean

flink-dependencies: ## Install Flink, its S3/Parquet/Kinesis jars and config for TARGET
	$(MAKE) -C app flink-dependencies

flink-sql: ## Write app/build/{raw,agg}.sql for TARGET (stream ARN from Terraform)
	$(MAKE) -C app flink-sql STREAM_ARN="$$($(MAKE) -s -C infra output NAME=stream_arn)"

flink-run: flink-sql ## Submit both jobs (raw + agg) to the running Flink cluster
	$(MAKE) -C app flink-run

flink-run-raw: flink-sql ## Submit only the raw job (records to S3 as-is)
	$(MAKE) -C app flink-run-raw

flink-run-agg: flink-sql ## Submit only the aggregation job
	$(MAKE) -C app flink-run-agg

flink-start: ## Start the local Flink cluster
	$(MAKE) -C app flink-start

flink-stop: ## Stop the local Flink cluster (and its running jobs)
	$(MAKE) -C app flink-stop

flink-restart: ## Restart the local Flink cluster, e.g. after flink-dependencies
	$(MAKE) -C app flink-restart

flink-clean: ## Stop the local Flink cluster and delete the Flink download and builds
	$(MAKE) -C app flink-clean

##@ Tests (tests/)

.PHONY: test

test: ## Integration tests against LocalStack and the running jobs (~3 min; ARGS='-k raw')
	$(MAKE) -C tests test
