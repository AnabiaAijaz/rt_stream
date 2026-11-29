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

# One EFO consumer per Flink job, so each job gets its own read throughput and
# subscriptions and neither can disturb the other
RAW_CONSUMER_NAME ?= rt-stream-efo-raw
AGG_CONSUMER_NAME ?= rt-stream-efo-agg

LOCALSTACK_URL := http://localhost:4566

# The Flink cluster's REST API and UI (the JobManager container's published port)
FLINK_REST ?= http://localhost:8081

# Read by local-run/docker-compose.yml and the app/sql templates
export AWS_REGION STREAM_NAME RAW_CONSUMER_NAME AGG_CONSUMER_NAME

# Containers run as the current user so files they write stay ours
DOCKER_RUN := docker run --rm --user $$(id -u):$$(id -g)

# Target settings: endpoint, bucket, credentials, AWS CLI, Terraform behaviour
TARGET_FILE := $(ROOT)/env/$(TARGET).mk
ifeq ($(wildcard $(TARGET_FILE)),)
$(error Unknown TARGET '$(TARGET)'; expected one of: $(basename $(notdir $(wildcard $(ROOT)/env/*.mk))))
endif
include $(TARGET_FILE)

# Lists every target with a `## description`, grouped by `##@` headers
.PHONY: help
help: ## Show this help
	@echo "TARGET=$(TARGET) (settings in env/$(TARGET).mk)"
	@awk 'BEGIN { FS = ":.*## " } \
		/^##@/ { printf "\n%s\n", substr($$0, 5) } \
		/^[a-zA-Z0-9_-]+:.*## / { printf "  %-26s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)
