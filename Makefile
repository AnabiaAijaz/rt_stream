# rt-stream: local Kinesis + S3 (LocalStack), Terraform infra and two Flink SQL
# jobs (raw records and per-postcode aggregates), each with its own EFO consumer.
#
# Each folder owns its own Makefile and can be used directly:
#   local-run/  LocalStack           (make -C local-run help)
#   infra/      Terraform            (make -C infra help)
#   app/        Flink image and jobs (make -C app help)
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

.PHONY: flink-image flink-sql flink-run flink-run-raw flink-run-agg \
	flink-start flink-stop flink-restart flink-logs flink-clean

flink-image: ## Build the Flink Docker image (Flink + Kinesis connector + Parquet jars)
	$(MAKE) -C app flink-image

flink-sql: ## Write app/build/{raw,agg}.sql for TARGET (stream ARN from Terraform)
	$(MAKE) -C app flink-sql STREAM_ARN="$$($(MAKE) -s -C infra output NAME=stream_arn)"

flink-run: flink-sql ## Submit both jobs (raw + agg) to the running Flink cluster
	$(MAKE) -C app flink-run

flink-run-raw: flink-sql ## Submit only the raw job (records to S3 as-is)
	$(MAKE) -C app flink-run-raw

flink-run-agg: flink-sql ## Submit only the aggregation job
	$(MAKE) -C app flink-run-agg

flink-start: ## Start the Flink cluster in Docker (builds the image if needed)
	$(MAKE) -C app flink-start

flink-stop: ## Stop and remove the Flink containers (and their running jobs)
	$(MAKE) -C app flink-stop

flink-restart: ## Restart the Flink cluster, e.g. after switching TARGET
	$(MAKE) -C app flink-restart

flink-logs: ## Follow the Flink JobManager and TaskManager logs
	$(MAKE) -C app flink-logs

flink-clean: ## Stop the Flink cluster, remove its image and the generated SQL
	$(MAKE) -C app flink-clean

##@ Tests (tests/)

.PHONY: test test-clean

test: ## Integration tests against LocalStack and the running jobs (~1 min; ARGS='-k raw')
	$(MAKE) -C tests test

test-clean: ## Remove the tests' image
	$(MAKE) -C tests clean

##@ Everything

.PHONY: clean

# Local only, whatever the TARGET: AWS resources stay (use tf-destroy for them).
# Terraform's state for LocalStack goes stale, which is harmless: the next
# tf-apply finds the resources gone and creates them again.
clean: ## Stop and remove Flink, LocalStack (and their data) and the images and files the project built
	$(MAKE) flink-clean
	$(MAKE) -C local-run clean
	$(MAKE) test-clean
	@echo "Cleaned up. Start again with: make tf-apply flink-start flink-run"
