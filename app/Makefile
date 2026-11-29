# Flink for the app: a Docker image with the connectors and formats the jobs
# need (app/Dockerfile), run as a JobManager and a TaskManager by
# local-run/docker-compose.yml, and the jobs' SQL. Endpoint and credentials come
# from the TARGET's file in env/.

include ../common.mk

# Versions, passed to app/Dockerfile
FLINK_VERSION        ?= 2.2.1
JAVA_VERSION         ?= 17
HADOOP_VERSION       ?= 3.3.6
AWS_CONNECTOR_COMMIT ?= 06f126f227b338de5ef41f96fadff4feea63a7a4

FLINK_IMAGE ?= rt-stream-flink:$(FLINK_VERSION)

# The Flink services, in their own compose profile
COMPOSE        := docker compose -f $(ROOT)/local-run/docker-compose.yml --profile flink
FLINK_SERVICES := jobmanager taskmanager

# Where the JobManager container sees app/build/ (mounted by the compose file)
CONTAINER_SQL_DIR := /opt/rt-stream/sql

# Independent Flink SQL jobs, each with its own sink and EFO consumer:
#   raw  every record, unparsed, to s3://$(S3_BUCKET)/page_views (app/sql/raw.sql.tmpl)
#   agg  per-postcode 1-minute counts to .../page_views_agg (app/sql/agg.sql.tmpl)
JOBS    := raw agg
SQL_DIR := $(ROOT)/app/sql
SQL_OUT := $(ROOT)/app/build

# The only ${VARS} filled into the templates; any other $ is left alone
SQL_VARS := $$STREAM_ARN $$AWS_REGION $$RAW_CONSUMER_NAME $$AGG_CONSUMER_NAME \
            $$S3_BUCKET $$FLINK_KINESIS_AWS_OPTIONS

# Each job runs at parallelism.default (1), and jobs never share slots, so the
# TaskManager needs one slot per job to run them all at once
FLINK_TASK_SLOTS := $(words $(JOBS))

# Read by the compose file (with this TARGET's FLINK_S3_PROPERTIES) and the
# app/sql templates (FLINK_KINESIS_AWS_OPTIONS)
export FLINK_IMAGE FLINK_VERSION FLINK_TASK_SLOTS FLINK_S3_PROPERTIES FLINK_KINESIS_AWS_OPTIONS

##@ Flink

.PHONY: flink-image flink-sql flink-run $(JOBS:%=flink-run-%) \
	flink-start flink-stop flink-restart flink-logs flink-clean

# Docker's layer cache keeps rebuilds quick; changing a version rebuilds
flink-image: ## Build the Flink image: Flink plus the Kinesis connector and Parquet jars
	docker build -t $(FLINK_IMAGE) \
		--build-arg FLINK_VERSION=$(FLINK_VERSION) \
		--build-arg JAVA_VERSION=$(JAVA_VERSION) \
		--build-arg HADOOP_VERSION=$(HADOOP_VERSION) \
		--build-arg AWS_CONNECTOR_COMMIT=$(AWS_CONNECTOR_COMMIT) \
		$(ROOT)/app

# STREAM_ARN comes from Terraform: the top-level `make flink-sql` passes it in
flink-sql: ## Fill in app/sql/*.sql.tmpl for TARGET into app/build/ (needs STREAM_ARN=...)
	$(if $(STREAM_ARN),,$(error flink-sql needs STREAM_ARN; run `make flink-sql` from the repo root))
	@mkdir -p $(SQL_OUT)
	@for job in $(JOBS); do \
		STREAM_ARN='$(STREAM_ARN)' S3_BUCKET='$(S3_BUCKET)' \
			envsubst '$(SQL_VARS)' < $(SQL_DIR)/$$job.sql.tmpl > $(SQL_OUT)/$$job.sql || exit 1; \
		echo "Wrote $(SQL_OUT)/$$job.sql for TARGET=$(TARGET)"; \
	done

# Each job is submitted on its own (sql-client returns once it's running), after
# starting the cluster if it isn't up and checking it has a free slot for every
# job being submitted. The client runs in the JobManager container, which has
# the jobs' jars.
flink-run:     RUN_JOBS := $(JOBS)
flink-run-raw: RUN_JOBS := raw
flink-run-agg: RUN_JOBS := agg

flink-run: ## Submit both jobs (from flink-sql), starting the Flink cluster if needed
flink-run-raw: ## Submit only the raw job
flink-run-agg: ## Submit only the aggregation job
flink-run $(JOBS:%=flink-run-%):
	@for job in $(RUN_JOBS); do test -f $(SQL_OUT)/$$job.sql \
		|| { echo "No $(SQL_OUT)/$$job.sql: run make flink-sql first" >&2; exit 1; }; done
	@curl -fsS -m 5 -o /dev/null $(FLINK_REST)/overview 2>/dev/null \
		|| { echo "Flink isn't running at $(FLINK_REST): starting it"; $(MAKE) flink-start; }
	@overview=$$(curl -fsS -m 5 $(FLINK_REST)/overview) \
		|| { echo "Flink isn't reachable at $(FLINK_REST): see make flink-logs" >&2; exit 1; }; \
	free=$$(echo "$$overview" | grep -o '"slots-available":[0-9]*' | cut -d: -f2); \
	need=$(words $(RUN_JOBS)); \
	[ "$$free" -ge "$$need" ] || { \
		echo "Flink has $$free free task slot(s); $$need needed (one per job)." >&2; \
		echo "Run make flink-restart, or cancel jobs you no longer need." >&2; exit 1; }
	@for job in $(RUN_JOBS); do \
		echo "Submitting $$job job ($(SQL_OUT)/$$job.sql)"; \
		$(COMPOSE) exec -T jobmanager bin/sql-client.sh -f $(CONTAINER_SQL_DIR)/$$job.sql || exit 1; \
	done

# The containers get this TARGET's S3 settings and, for TARGET=aws, the AWS
# credentials in your shell (see env/aws.mk), so restart after switching TARGET.
# app/build is created first: Docker would create a missing mount as root.
flink-start: flink-image ## Start the Flink cluster (UI at FLINK_REST) and wait until it's ready
	@mkdir -p $(SQL_OUT)
	$(COMPOSE) up -d --wait $(FLINK_SERVICES)

# Running jobs stop with the cluster; resubmit them with flink-run
flink-stop: ## Stop and remove the Flink containers (and their running jobs)
	$(COMPOSE) rm -sf $(FLINK_SERVICES)

flink-restart: ## Restart the Flink cluster, e.g. after switching TARGET
	$(MAKE) flink-stop
	$(MAKE) flink-start

flink-logs: ## Follow the JobManager and TaskManager logs
	$(COMPOSE) logs -f $(FLINK_SERVICES)

flink-clean: ## Stop the Flink cluster, remove its image and the generated SQL (app/build/)
	$(MAKE) flink-stop
	docker image rm -f $(FLINK_IMAGE)
	rm -rf $(SQL_OUT)
