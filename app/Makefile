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

SQL_TEMPLATE := $(ROOT)/app/streaming_app.sql.tmpl
SQL_FILE     := $(ROOT)/app/build/streaming_app.sql

# The only ${VARS} filled into the template; any other $ is left alone
SQL_VARS := $$STREAM_ARN $$AWS_REGION $$CONSUMER_NAME $$S3_BUCKET $$FLINK_KINESIS_AWS_OPTIONS

# Multi-line target settings, exported so recipes can read them from the shell
export FLINK_KINESIS_AWS_OPTIONS FLINK_S3_CONFIG

# Marks the part of config.yaml that flink-s3 owns
S3_BEGIN := \# BEGIN rt-stream s3 (managed by make flink-s3, TARGET-specific)
S3_END   := \# END rt-stream s3

MVN := $(DOCKER_RUN) \
	-v $(AWS_CONNECTOR_SRC):/src -w /src \
	-v $(FLINK_DIR)/.m2:/m2 -e MAVEN_CONFIG=/m2 -e HOME=/tmp \
	$(MVN_IMAGE) mvn -B -Dmaven.repo.local=/m2/repository

##@ Flink

.PHONY: flink-download flink-s3 flink-parquet flink-kinesis-connector flink-sql flink-run

flink-download: $(FLINK_BIN) ## Download and extract Flink (checksum verified)

# Rewrites its block on every run, so switching TARGET updates it. Also drops
# the unmarked `s3:` section that older versions of this target appended.
flink-s3: $(S3_PLUGIN) ## Enable the S3 filesystem plugin and set its s3: config for TARGET
	@awk -v begin='$(S3_BEGIN)' -v end='$(S3_END)' ' \
		$$0 == begin { skip = 1 } \
		skip { if ($$0 == end) skip = 0; next } \
		/^s3:/ { legacy = 1; next } \
		legacy && /^  / { next } \
		{ legacy = 0; print }' $(FLINK_CONFIG) > $(FLINK_CONFIG).tmp
	@printf '%s\n%s\n%s\n' '$(S3_BEGIN)' "$$FLINK_S3_CONFIG" '$(S3_END)' >> $(FLINK_CONFIG).tmp
	@mv $(FLINK_CONFIG).tmp $(FLINK_CONFIG)
	@echo "S3 filesystem configured for TARGET=$(TARGET) in $(FLINK_CONFIG)"

flink-parquet: $(PARQUET_JARS) ## Install the Parquet SQL format and its Hadoop client
	@echo "Parquet format installed in $(FLINK_LIB)"

flink-kinesis-connector: $(KINESIS_JAR) ## Build the Kinesis SQL connector from source
	@echo "Kinesis connector installed at $(KINESIS_JAR)"

# STREAM_ARN comes from Terraform: the top-level `make flink-sql` passes it in
flink-sql: ## Fill in streaming_app.sql.tmpl for TARGET (needs STREAM_ARN=...)
	$(if $(STREAM_ARN),,$(error flink-sql needs STREAM_ARN; run `make flink-sql` from the repo root))
	@mkdir -p $(dir $(SQL_FILE))
	@STREAM_ARN='$(STREAM_ARN)' S3_BUCKET='$(S3_BUCKET)' \
		envsubst '$(SQL_VARS)' < $(SQL_TEMPLATE) > $(SQL_FILE)
	@echo "Wrote $(SQL_FILE) for TARGET=$(TARGET)"

flink-run: ## Submit app/build/streaming_app.sql (from flink-sql) to the running Flink cluster
	@test -f $(SQL_FILE) || { echo "No $(SQL_FILE): run make flink-sql first" >&2; exit 1; }
	$(FLINK_HOME)/bin/sql-client.sh -f $(SQL_FILE)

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
