# Shared by every Makefile in the repo: `include` it (with the right relative
# path) before defining any targets.

ROOT := $(abspath $(dir $(lastword $(MAKEFILE_LIST))))

.DEFAULT_GOAL := help
MAKEFLAGS += --no-print-directory

# Where to run: a file in env/ (local = LocalStack, aws = a real account).
# Pick one per command, e.g. `make tf-plan TARGET=aws`.
TARGET ?= local

# AWS resources. Override on the command line, e.g.
# `make generate-data STREAM_NAME=other`; overrides reach sub-makes automatically.
AWS_REGION    ?= us-east-1
STREAM_NAME   ?= rt-stream
SHARD_COUNT   ?= 1

# The jobs' Paimon warehouse (catalog), in this folder of S3_BUCKET, and the
# database in it that holds their tables
PAIMON_PREFIX   := paimon
PAIMON_DATABASE := rt_stream

LOCALSTACK_URL := http://localhost:4566

# The Flink cluster's REST API and UI, through the basic-auth proxy in front of
# the JobManager (flink-proxy in local-run/docker-compose.yml), and its credentials
FLINK_REST          ?= http://localhost:8081
FLINK_REST_USER     ?= test
FLINK_REST_PASSWORD ?= test

# Read by local-run/docker-compose.yml, the app/sql templates and the curl calls
# to FLINK_REST
export AWS_REGION STREAM_NAME FLINK_REST_USER FLINK_REST_PASSWORD

# Containers run as the current user so files they write stay ours
DOCKER_RUN := docker run --rm --user $$(id -u):$$(id -g)

# Target settings: endpoint, bucket, credentials, AWS CLI, Terraform behaviour
TARGET_FILE := $(ROOT)/env/$(TARGET).mk
ifeq ($(wildcard $(TARGET_FILE)),)
$(error Unknown TARGET '$(TARGET)'; expected one of: $(basename $(notdir $(wildcard $(ROOT)/env/*.mk))))
endif
include $(TARGET_FILE)

# AWS CLI v2 for this TARGET (endpoint and credentials from AWS_CREDENTIALS_DOCKER).
# It reads blobs (record Data) as raw text, not base64. AWS_CLI_FLAGS adds
# docker flags, e.g. a mount for `s3 sync`.
AWS_CLI_IMAGE ?= amazon/aws-cli:2.31.0
AWS_CLI = $(DOCKER_RUN) -i --network host -e HOME=/tmp $(AWS_CREDENTIALS_DOCKER) \
	$(AWS_CLI_FLAGS) $(AWS_CLI_IMAGE) --region $(AWS_REGION) --cli-binary-format raw-in-base64-out

# Prerequisite for targets that need LocalStack: starts it if TARGET uses it
LOCALSTACK := $(if $(USES_LOCALSTACK),localstack)

.PHONY: localstack
localstack:
	@$(MAKE) -C $(ROOT)/local-run localstack-up

# Lists every target with a `## description`, grouped by `##@` headers, from
# HELP_FILES (default: this Makefile and what it includes)
HELP_FILES ?= $(MAKEFILE_LIST)

.PHONY: help
help: ## Show this help
	@echo "TARGET=$(TARGET) (settings in env/$(TARGET).mk)"
	@awk 'BEGIN { FS = ":.*## " } \
		/^##@/ { printf "\n%s\n", substr($$0, 5) } \
		/^[a-zA-Z0-9_-]+:.*## / { printf "  %-26s %s\n", $$1, $$2 }' $(HELP_FILES)
