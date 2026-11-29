# LocalStack (Kinesis + S3) for running the pipeline locally, plus test-data
# helpers. `s3` and `put` work against any TARGET (they use its AWS_CLI); they
# only start LocalStack when the target uses it.

include ../common.mk

COMPOSE := docker compose

# `up` when the target runs on LocalStack, nothing otherwise
NEEDS_UP := $(if $(USES_LOCALSTACK),up)

##@ LocalStack

.PHONY: up s3 put down

up: ## Start LocalStack and wait until it's healthy
	$(COMPOSE) up -d --wait localstack

s3: $(NEEDS_UP) ## Create the S3 bucket
	@$(AWS_CLI) s3api head-bucket --bucket $(S3_BUCKET) >/dev/null 2>&1 \
		|| $(AWS_CLI) s3 mb s3://$(S3_BUCKET)
	@echo "S3 bucket ready: s3://$(S3_BUCKET) (TARGET=$(TARGET))"

# Random records: gen_records.py prints one put-records JSON batch per line.
put: N ?= 10
put: $(NEEDS_UP) ## Put N random records (N=10), or one record with DATA='{...}'
ifdef DATA
	$(AWS_CLI) kinesis put-record --stream-name $(STREAM_NAME) --partition-key test \
		--data '$(DATA)'
else
	@python3 -I $(ROOT)/scripts/gen_records.py $(N) $(STREAM_NAME) | while read -r batch; do \
		failed=$$($(AWS_CLI) kinesis put-records --cli-input-json "$$batch" \
			--query FailedRecordCount --output text </dev/null) || exit 1; \
		[ "$$failed" = 0 ] || { echo "failed records: $$failed" >&2; exit 1; }; \
	done
	@echo "Put $(N) random records on $(STREAM_NAME) (TARGET=$(TARGET))"
endif

down: ## Stop and remove all LocalStack containers
	$(COMPOSE) --profile kinesis down
