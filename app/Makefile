# Flink install, the connectors/formats the app needs, and the app itself.
# Flink lives in $(FLINK_DIR); restart it after adding jars or config.
# Endpoint and credentials come from the TARGET's file in env/.

include ../common.mk

# Versions
FLINK_VERSION        ?= 2.2.1
FLINK_SCALA          ?= 2.12
HADOOP_VERSION       ?= 3.3.6
AWS_CONNECTOR_COMMIT ?= 06f126f227b338de5ef41f96fadff4feea63a7a4
MVN_IMAGE            ?= maven:3.9-eclipse-temurin-17

# Sources
AWS_CONNECTOR_REPO ?= https://github.com/apache/flink-connector-aws.git
MAVEN_CENTRAL      := https://repo1.maven.org/maven2

# Paths
FLINK_DIR    ?= $(ROOT)/flink
FLINK_TGZ    := flink-$(FLINK_VERSION)-bin-scala_$(FLINK_SCALA).tgz
FLINK_URL    := https://archive.apache.org/dist/flink/flink-$(FLINK_VERSION)/$(FLINK_TGZ)
FLINK_HOME   := $(FLINK_DIR)/flink-$(FLINK_VERSION)
FLINK_BIN    := $(FLINK_HOME)/bin/flink
FLINK_LIB    := $(FLINK_HOME)/lib
FLINK_CONFIG := $(FLINK_HOME)/conf/config.yaml

S3_PLUGIN := $(FLINK_HOME)/plugins/s3-fs-hadoop/flink-s3-fs-hadoop-$(FLINK_VERSION).jar

PARQUET_JARS := $(FLINK_LIB)/flink-sql-parquet-$(FLINK_VERSION).jar \
                $(FLINK_LIB)/hadoop-client-api-$(HADOOP_VERSION).jar \
                $(FLINK_LIB)/hadoop-client-runtime-$(HADOOP_VERSION).jar

AWS_CONNECTOR_SRC   := $(FLINK_DIR)/flink-connector-aws
AWS_CONNECTOR_STAMP := $(AWS_CONNECTOR_SRC)/.commit-$(AWS_CONNECTOR_COMMIT)
KINESIS_MODULE      := flink-connector-aws/flink-sql-connector-aws-kinesis-streams
KINESIS_JAR         := $(FLINK_LIB)/flink-sql-connector-aws-kinesis-streams.jar

# Independent Flink SQL jobs, each with its own sink and EFO consumer:
#   raw  every record to s3://$(S3_BUCKET)/page_views      (app/sql/raw.sql.tmpl)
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
FLINK_REST       ?= http://localhost:8081

# Multi-line target settings, exported so recipes can read them from the shell
export FLINK_KINESIS_AWS_OPTIONS FLINK_S3_CONFIG

# Marks the part of config.yaml that flink-dependencies owns. Matched by the
# prefix, so blocks written under an older marker text are replaced too.
S3_BEGIN := \# BEGIN rt-stream s3
S3_END   := \# END rt-stream s3

MVN := $(DOCKER_RUN) \
	-v $(AWS_CONNECTOR_SRC):/src -w /src \
	-v $(FLINK_DIR)/.m2:/m2 -e MAVEN_CONFIG=/m2 -e HOME=/tmp \
	$(MVN_IMAGE) mvn -B -Dmaven.repo.local=/m2/repository

##@ Flink

.PHONY: flink-dependencies flink-sql flink-run $(JOBS:%=flink-run-%) \
	flink-start flink-stop flink-restart flink-clean

# Jars are only fetched or built when missing. config.yaml is rewritten on every
# run, so switching TARGET updates its s3: settings:
#  - s3: replaces its own block, and drops the unmarked `s3:` section that
#    older versions of this Makefile appended
#  - numberOfTaskSlots is edited in place: a second, flat
#    `taskmanager.numberOfTaskSlots` key would clash with the nested one
flink-dependencies: $(S3_PLUGIN) $(PARQUET_JARS) $(KINESIS_JAR) ## Install Flink, its S3/Parquet/Kinesis jars and config for TARGET
	@grep -qE '^  numberOfTaskSlots:' $(FLINK_CONFIG) \
		|| { echo "No taskmanager numberOfTaskSlots in $(FLINK_CONFIG)" >&2; exit 1; }
	@awk -v begin='$(S3_BEGIN)' -v end='$(S3_END)' -v slots='$(FLINK_TASK_SLOTS)' ' \
		index($$0, begin) == 1 { skip = 1 } \
		skip { if ($$0 == end) skip = 0; next } \
		/^s3:/ { legacy = 1; next } \
		legacy && /^  / { next } \
		{ legacy = 0 } \
		/^  numberOfTaskSlots:/ { $$0 = "  numberOfTaskSlots: " slots } \
		{ print }' $(FLINK_CONFIG) > $(FLINK_CONFIG).tmp
	@printf '%s\n%s\n%s\n' '$(S3_BEGIN) (managed by make flink-dependencies, TARGET-specific)' \
		"$$FLINK_S3_CONFIG" '$(S3_END)' >> $(FLINK_CONFIG).tmp
	@mv $(FLINK_CONFIG).tmp $(FLINK_CONFIG)
	@echo "Flink $(FLINK_VERSION) ready in $(FLINK_HOME): S3 plugin, Parquet and Kinesis jars;"
	@echo "config: s3 for TARGET=$(TARGET), $(FLINK_TASK_SLOTS) task slots. Restart Flink to apply."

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
# checking the cluster has a free slot for every job being submitted
flink-run:     RUN_JOBS := $(JOBS)
flink-run-raw: RUN_JOBS := raw
flink-run-agg: RUN_JOBS := agg

flink-run: ## Submit both jobs (from flink-sql) to the running Flink cluster
flink-run-raw: ## Submit only the raw job
flink-run-agg: ## Submit only the aggregation job
flink-run $(JOBS:%=flink-run-%):
	@for job in $(RUN_JOBS); do test -f $(SQL_OUT)/$$job.sql \
		|| { echo "No $(SQL_OUT)/$$job.sql: run make flink-sql first" >&2; exit 1; }; done
	@overview=$$(curl -fsS -m 5 $(FLINK_REST)/overview) \
		|| { echo "Flink isn't reachable at $(FLINK_REST): start it with $(FLINK_HOME)/bin/start-cluster.sh" >&2; exit 1; }; \
	free=$$(echo "$$overview" | grep -o '"slots-available":[0-9]*' | cut -d: -f2); \
	need=$(words $(RUN_JOBS)); \
	[ "$$free" -ge "$$need" ] || { \
		echo "Flink has $$free free task slot(s); $$need needed (one per job)." >&2; \
		echo "Run make flink-dependencies and flink-restart, or cancel jobs you no longer need." >&2; exit 1; }
	@for job in $(RUN_JOBS); do \
		echo "Submitting $$job job ($(SQL_OUT)/$$job.sql)"; \
		$(FLINK_HOME)/bin/sql-client.sh -f $(SQL_OUT)/$$job.sql || exit 1; \
	done

# Local standalone cluster (JobManager + TaskManager). For TARGET=aws, start it
# from a shell with your AWS credentials: the jobs read them from its processes.
flink-start: $(FLINK_BIN) ## Start the local Flink cluster (UI at FLINK_REST)
	$(FLINK_HOME)/bin/start-cluster.sh

# Running jobs stop with the cluster; resubmit them with flink-run
flink-stop: ## Stop the local Flink cluster (and its running jobs)
	$(FLINK_HOME)/bin/stop-cluster.sh

flink-restart: ## Restart the local Flink cluster, e.g. after flink-dependencies
	$(MAKE) flink-stop
	$(MAKE) flink-start

# Everything in $(FLINK_DIR) is downloaded or built: the Flink distribution
# (with its jars and config), the connector source and the Maven cache.
# `make flink-dependencies` puts it all back.
flink-clean: ## Stop the local Flink cluster and delete everything in FLINK_DIR
	$(if $(filter-out / $(ROOT),$(abspath $(FLINK_DIR))),,$(error Refusing to delete FLINK_DIR='$(FLINK_DIR)'))
	@if [ -x $(FLINK_HOME)/bin/stop-cluster.sh ]; then $(FLINK_HOME)/bin/stop-cluster.sh; fi
	rm -rf $(FLINK_DIR)
	@echo "Removed $(FLINK_DIR)"

# --- Flink distribution ---

$(FLINK_BIN):
	@mkdir -p $(FLINK_DIR)
	curl -fL --retry 3 -o $(FLINK_DIR)/$(FLINK_TGZ) $(FLINK_URL)
	curl -fsSL -o $(FLINK_DIR)/$(FLINK_TGZ).sha512 $(FLINK_URL).sha512
	cd $(FLINK_DIR) && sha512sum -c $(FLINK_TGZ).sha512
	tar -xzf $(FLINK_DIR)/$(FLINK_TGZ) -C $(FLINK_DIR)
	rm -f $(FLINK_DIR)/$(FLINK_TGZ) $(FLINK_DIR)/$(FLINK_TGZ).sha512
	@touch $@
	@echo "Flink installed at $(FLINK_HOME)"

# --- S3 filesystem plugin (ships in opt/, enabled by copying into plugins/) ---

$(S3_PLUGIN): $(FLINK_BIN)
	@mkdir -p $(dir $@)
	cp $(FLINK_HOME)/opt/flink-s3-fs-hadoop-$(FLINK_VERSION).jar $@

# --- Parquet format jars, from Maven Central ---

$(FLINK_LIB)/flink-sql-parquet-%.jar: | $(FLINK_BIN)
	$(call fetch-jar,org/apache/flink/flink-sql-parquet/$*,$(notdir $@),$@)

$(FLINK_LIB)/hadoop-client-%-$(HADOOP_VERSION).jar: | $(FLINK_BIN)
	$(call fetch-jar,org/apache/hadoop/hadoop-client-$*/$(HADOOP_VERSION),$(notdir $@),$@)

# $(call fetch-jar,<maven dir>,<file>,<dest>): download from Maven Central, verify sha1
define fetch-jar
	curl -fL --retry 3 -o $(3).tmp $(MAVEN_CENTRAL)/$(1)/$(2)
	echo "$$(curl -fsSL $(MAVEN_CENTRAL)/$(1)/$(2).sha1 | cut -c1-40)  $(3).tmp" | sha1sum -c -
	mv $(3).tmp $(3)
endef

# --- Kinesis connector, built from flink-connector-aws at a pinned commit ---

$(KINESIS_JAR): $(FLINK_BIN) $(AWS_CONNECTOR_STAMP)
	@mkdir -p $(FLINK_DIR)/.m2
	$(MVN) clean package -DskipTests -Dflink.version=$(FLINK_VERSION) \
		-pl $(KINESIS_MODULE) -am
	cp $$(ls $(AWS_CONNECTOR_SRC)/$(KINESIS_MODULE)/target/flink-sql-connector-aws-kinesis-streams-*.jar \
		| grep -vE -- '-(sources|tests|test-sources)\.jar$$' | head -1) $@

# Stamp file: re-fetches the source whenever AWS_CONNECTOR_COMMIT changes
$(AWS_CONNECTOR_STAMP):
	@if [ ! -d $(AWS_CONNECTOR_SRC)/.git ]; then git init -q $(AWS_CONNECTOR_SRC) \
		&& git -C $(AWS_CONNECTOR_SRC) remote add origin $(AWS_CONNECTOR_REPO); fi
	git -C $(AWS_CONNECTOR_SRC) fetch --depth 1 origin $(AWS_CONNECTOR_COMMIT)
	git -C $(AWS_CONNECTOR_SRC) checkout -q --force FETCH_HEAD
	@rm -f $(AWS_CONNECTOR_SRC)/.commit-*
	@touch $@
