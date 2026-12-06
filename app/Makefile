# Flink for the app: a Docker image with the connectors and formats the jobs
# need (app/Dockerfile), run as a JobManager and a TaskManager by
# local-run/docker-compose.yml, and the jobs' SQL. Endpoint and credentials come
# from the TARGET's file in env/.

include ../common.mk

# Versions, passed to app/Dockerfile
FLINK_VERSION        ?= 2.2.1
JAVA_VERSION         ?= 17
HADOOP_VERSION       ?= 3.3.6
PAIMON_VERSION       ?= 2.1.1
AWS_CONNECTOR_COMMIT ?= 06f126f227b338de5ef41f96fadff4feea63a7a4

FLINK_IMAGE ?= rt-stream-flink:$(FLINK_VERSION)

# The Flink services, in their own compose profile, with Prometheus scraping
# their metrics
COMPOSE        := docker compose -f $(ROOT)/local-run/docker-compose.yml --profile flink
FLINK_SERVICES := jobmanager taskmanager flink-proxy prometheus

# curl for FLINK_REST, with its basic-auth credentials (common.mk)
FLINK_CURL := curl -fsS -m 5 -u "$$FLINK_REST_USER:$$FLINK_REST_PASSWORD"

# Where the JobManager container sees app/build/ (mounted by the compose file)
CONTAINER_SQL_DIR := /opt/rt-stream/sql

# Independent Flink SQL jobs, each polling the stream and writing to its own
# Paimon table in the warehouse at s3://$(S3_BUCKET)/$(PAIMON_PREFIX), database
# $(PAIMON_DATABASE) (common.mk):
#   raw  every record, unparsed, to page_views, append-only (app/sql/raw.sql.tmpl)
#   agg  per-postcode 1-minute counts to page_views_agg, whose
#        aggregation merge engine sums them per key (app/sql/agg.sql.tmpl)
JOBS    := raw agg
SQL_DIR := $(ROOT)/app/sql
SQL_OUT := $(ROOT)/app/build

# Each job checkpoints to s3://$(S3_BUCKET)/$(CHECKPOINT_PREFIX)/<job>/
CHECKPOINT_PREFIX := checkpoints

# Where flink-run starts each job: `latest` resumes it from its newest
# checkpoint in S3 (or starts fresh if it has none); `none` starts it fresh, e.g.
# after a change to its SQL that the checkpoint's state no longer fits
RESTORE ?= latest
ifeq ($(filter latest none,$(RESTORE)),)
$(error Unknown RESTORE '$(RESTORE)'; expected latest or none)
endif

# The only ${VARS} filled into the templates; any other $ is left alone
SQL_VARS := $$STREAM_ARN $$AWS_REGION $$PAIMON_WAREHOUSE $$PAIMON_DATABASE $$CHECKPOINT_DIR $$FLINK_KINESIS_AWS_OPTIONS

# Each job runs at parallelism.default (1), and jobs never share slots, so the
# TaskManager needs one slot per job to run them all at once
FLINK_TASK_SLOTS := $(words $(JOBS))

# Read by the compose file (with this TARGET's FLINK_S3_PROPERTIES) and the
# app/sql templates (FLINK_KINESIS_AWS_OPTIONS)
export FLINK_IMAGE FLINK_TASK_SLOTS FLINK_S3_PROPERTIES FLINK_KINESIS_AWS_OPTIONS

##@ Flink (app/)

.PHONY: flink-image flink-sql flink-run $(JOBS:%=flink-run-%) \
	flink-start flink-stop flink-restart flink-logs flink-clean

# Docker's layer cache keeps rebuilds quick; changing a version rebuilds
flink-image: ## Build the Flink image: Flink plus the Kinesis connector, Paimon and the S3 plugin
	docker build -t $(FLINK_IMAGE) \
		--build-arg FLINK_VERSION=$(FLINK_VERSION) \
		--build-arg JAVA_VERSION=$(JAVA_VERSION) \
		--build-arg HADOOP_VERSION=$(HADOOP_VERSION) \
		--build-arg PAIMON_VERSION=$(PAIMON_VERSION) \
		--build-arg AWS_CONNECTOR_COMMIT=$(AWS_CONNECTOR_COMMIT) \
		$(ROOT)/app

# The stream's ARN comes from Terraform's state for this TARGET
flink-sql: ## Write app/build/{raw,agg}.sql for TARGET (stream ARN from Terraform)
	@mkdir -p $(SQL_OUT)
	@arn=$$($(MAKE) -s -C $(ROOT)/infra tf-output NAME=stream_arn) && [ -n "$$arn" ] \
		|| { echo "No stream ARN from Terraform: run make tf-apply" >&2; exit 1; }; \
	for job in $(JOBS); do \
		STREAM_ARN="$$arn" PAIMON_WAREHOUSE='s3a://$(S3_BUCKET)/$(PAIMON_PREFIX)' \
			PAIMON_DATABASE='$(PAIMON_DATABASE)' \
			CHECKPOINT_DIR="s3a://$(S3_BUCKET)/$(CHECKPOINT_PREFIX)/$$job" \
			envsubst '$(SQL_VARS)' < $(SQL_DIR)/$$job.sql.tmpl > $(SQL_OUT)/$$job.sql || exit 1; \
		echo "Wrote $(SQL_OUT)/$$job.sql for TARGET=$(TARGET)"; \
	done

# Each job is submitted on its own (sql-client returns once it's running), after
# writing its SQL, starting the cluster if it isn't up and checking it has a
# free slot for every job being submitted. The client runs in the JobManager
# container, which has the jobs' jars.
# With RESTORE=latest, a job resumes from the newest completed checkpoint (one
# with a _metadata file) under its folder in S3, whichever run of the job wrote it.
flink-run:     RUN_JOBS := $(JOBS)
flink-run-raw: RUN_JOBS := raw
flink-run-agg: RUN_JOBS := agg

flink-run: ## Submit both jobs (raw + agg) from their latest checkpoints (RESTORE=none: fresh), starting the Flink cluster if needed
flink-run-raw: ## Submit only the raw job (records to Paimon as-is)
flink-run-agg: ## Submit only the aggregation job
flink-run $(JOBS:%=flink-run-%): flink-sql
	@$(FLINK_CURL) -o /dev/null $(FLINK_REST)/overview 2>/dev/null \
		|| { echo "Flink isn't running at $(FLINK_REST): starting it"; $(MAKE) flink-start; }
	@overview=$$($(FLINK_CURL) $(FLINK_REST)/overview) \
		|| { echo "Flink isn't reachable at $(FLINK_REST): see make flink-logs" >&2; exit 1; }; \
	free=$$(echo "$$overview" | grep -o '"slots-available":[0-9]*' | cut -d: -f2); \
	need=$(words $(RUN_JOBS)); \
	[ "$$free" -ge "$$need" ] || { \
		echo "Flink has $$free free task slot(s); $$need needed (one per job)." >&2; \
		echo "Run make flink-restart, or cancel jobs you no longer need." >&2; exit 1; }
	@for job in $(RUN_JOBS); do \
		from=; \
		if [ $(RESTORE) = latest ]; then \
			found=$$($(AWS_CLI) s3api list-objects-v2 --bucket $(S3_BUCKET) \
				--prefix $(CHECKPOINT_PREFIX)/$$job/ --output text \
				--query "Contents[?ends_with(Key, '/_metadata')].[LastModified, Key]" \
				</dev/null) || exit 1; \
			key=$$(printf '%s\n' "$$found" | sort | tail -n 1 | cut -s -f 2); \
			[ -z "$$key" ] || from=s3a://$(S3_BUCKET)/$${key%/_metadata}; \
		fi; \
		echo "Submitting $$job job ($(SQL_OUT)/$$job.sql) from $${from:-the start (no checkpoint)}"; \
		$(COMPOSE) exec -T jobmanager bin/sql-client.sh \
			$${from:+-D execution.state-recovery.path=$$from} \
			-f $(CONTAINER_SQL_DIR)/$$job.sql || exit 1; \
	done

# The containers get this TARGET's S3 settings and, for TARGET=aws, the AWS
# credentials in your shell (see env/aws.mk), so restart after switching TARGET.
# app/build is created first: Docker would create a missing mount as root.
flink-start: flink-image ## Start the Flink cluster in Docker (UI at FLINK_REST) and Prometheus (http://localhost:9090), building the image if needed
	@mkdir -p $(SQL_OUT)
	$(COMPOSE) up -d --wait $(FLINK_SERVICES)

# Running jobs stop with the cluster; resubmit them with flink-run. Prometheus's
# data (an anonymous volume) goes too.
flink-stop: ## Stop and remove the Flink containers (and their running jobs) and Prometheus
	$(COMPOSE) rm -sfv $(FLINK_SERVICES)

flink-restart: ## Restart the Flink cluster, e.g. after switching TARGET
	$(MAKE) flink-stop
	$(MAKE) flink-start

flink-logs: ## Follow the JobManager, TaskManager, proxy and Prometheus logs
	$(COMPOSE) logs -f $(FLINK_SERVICES)

flink-clean: ## Stop the Flink cluster, remove its image and the generated SQL (app/build/)
	$(MAKE) flink-stop
	docker image rm -f $(FLINK_IMAGE)
	rm -rf $(SQL_OUT)
