AWS_REGION    ?= us-east-1
STREAM_NAME   ?= rt-stream
CONSUMER_NAME ?= rt-stream-efo
SHARD_COUNT   ?= 1
S3_BUCKET     ?= rt-stream-bucket

export AWS_REGION STREAM_NAME CONSUMER_NAME

COMPOSE  := docker compose
AWSLOCAL := $(COMPOSE) exec -T localstack awslocal --region $(AWS_REGION)

TF_IMAGE ?= hashicorp/terraform:1.17.2
TF := docker run --rm --network host --user $$(id -u):$$(id -g) \
	-v $(CURDIR)/infra:/work -w /work -e HOME=/work/.terraform \
	-e TF_VAR_aws_region=$(AWS_REGION) -e TF_VAR_stream_name=$(STREAM_NAME) \
	-e TF_VAR_consumer_name=$(CONSUMER_NAME) -e TF_VAR_shard_count=$(SHARD_COUNT) \
	-e TF_VAR_s3_bucket=$(S3_BUCKET) \
	$(TF_IMAGE)

FLINK_VERSION ?= 2.2.1
FLINK_SCALA   ?= 2.12
FLINK_DIR     ?= $(CURDIR)/flink
FLINK_TGZ     := flink-$(FLINK_VERSION)-bin-scala_$(FLINK_SCALA).tgz
FLINK_URL     := https://archive.apache.org/dist/flink/flink-$(FLINK_VERSION)/$(FLINK_TGZ)
FLINK_HOME    := $(FLINK_DIR)/flink-$(FLINK_VERSION)

# Flink AWS connectors, built from source at a pinned commit
AWS_CONNECTOR_REPO   ?= https://github.com/apache/flink-connector-aws.git
AWS_CONNECTOR_COMMIT ?= 06f126f227b338de5ef41f96fadff4feea63a7a4
AWS_CONNECTOR_SRC    := $(FLINK_DIR)/flink-connector-aws
KINESIS_MODULE       := flink-connector-aws/flink-sql-connector-aws-kinesis-streams
KINESIS_JAR          := $(FLINK_HOME)/lib/flink-sql-connector-aws-kinesis-streams.jar
MVN_IMAGE            ?= maven:3.9-eclipse-temurin-17
MVN := docker run --rm --user $$(id -u):$$(id -g) \
	-v $(AWS_CONNECTOR_SRC):/src -w /src \
	-v $(FLINK_DIR)/.m2:/m2 -e MAVEN_CONFIG=/m2 -e HOME=/tmp \
	$(MVN_IMAGE) mvn -B -Dmaven.repo.local=/m2/repository

.PHONY: flink-download flink-kinesis-connector flink-s3 flink-parquet localstack-up kinesis-efo kinesis-put s3 down tf-init tf-plan tf-apply tf-destroy tf

## Start LocalStack (Kinesis + S3) and wait until it's healthy
localstack-up:
	$(COMPOSE) up -d --wait localstack

## Create the Kinesis stream and register its EFO consumer (via Terraform)
kinesis-efo: tf-apply

## Put N random page-view JSON records on the stream (make kinesis-put N=1000),
## or a single custom record with DATA='{"user_id": 1, ...}'
kinesis-put: N ?= 10
kinesis-put: localstack-up
ifdef DATA
	$(AWSLOCAL) kinesis put-record --stream-name $(STREAM_NAME) --partition-key test \
		--data '$(DATA)'
else
	@python3 -I scripts/gen_records.py $(N) $(STREAM_NAME) | while read -r batch; do \
		failed=$$($(AWSLOCAL) kinesis put-records --cli-input-json "$$batch" \
			--query FailedRecordCount --output text </dev/null) || exit 1; \
		[ "$$failed" = 0 ] || { echo "failed records: $$failed" >&2; exit 1; }; \
	done
	@echo "Put $(N) random records on $(STREAM_NAME)"
endif

## Start LocalStack and create the S3 bucket
s3: localstack-up
	@$(AWSLOCAL) s3api head-bucket --bucket $(S3_BUCKET) >/dev/null 2>&1 \
		|| $(AWSLOCAL) s3 mb s3://$(S3_BUCKET)
	@echo "S3 ready at http://localhost:4566 (bucket: s3://$(S3_BUCKET))"

## Terraform (AWS provider -> LocalStack). Resources defined in infra/
tf-init:
	$(TF) init

tf-plan: localstack-up tf-init
	$(TF) plan

tf-apply: localstack-up tf-init
	$(TF) apply -auto-approve

tf-destroy: localstack-up
	$(TF) destroy -auto-approve

## Run any terraform command: make tf ARGS="state list"
tf:
	$(TF) $(ARGS)

## Download and extract Flink $(FLINK_VERSION) into flink/ (checksum verified)
flink-download: $(FLINK_HOME)/bin/flink

$(FLINK_HOME)/bin/flink:
	@mkdir -p $(FLINK_DIR)
	curl -fL --retry 3 -o $(FLINK_DIR)/$(FLINK_TGZ) $(FLINK_URL)
	curl -fsSL -o $(FLINK_DIR)/$(FLINK_TGZ).sha512 $(FLINK_URL).sha512
	cd $(FLINK_DIR) && sha512sum -c $(FLINK_TGZ).sha512
	tar -xzf $(FLINK_DIR)/$(FLINK_TGZ) -C $(FLINK_DIR)
	rm -f $(FLINK_DIR)/$(FLINK_TGZ) $(FLINK_DIR)/$(FLINK_TGZ).sha512
	@touch $@
	@echo "Flink installed at $(FLINK_HOME)"

## Enable the S3 filesystem plugin and point it at LocalStack (restart Flink after)
S3_PLUGIN := $(FLINK_HOME)/plugins/s3-fs-hadoop/flink-s3-fs-hadoop-$(FLINK_VERSION).jar
flink-s3: $(S3_PLUGIN)
	@grep -q '^s3:' $(FLINK_HOME)/conf/config.yaml || printf '%s\n' \
		's3:' \
		'  endpoint: http://localhost:4566' \
		'  path.style.access: true' \
		'  access-key: test' \
		'  secret-key: test' >> $(FLINK_HOME)/conf/config.yaml
	@echo "S3 filesystem configured for LocalStack in $(FLINK_HOME)/conf/config.yaml"

$(S3_PLUGIN): $(FLINK_HOME)/bin/flink
	@mkdir -p $(dir $@)
	cp $(FLINK_HOME)/opt/flink-s3-fs-hadoop-$(FLINK_VERSION).jar $@

## Install the Parquet SQL format plus the shaded Hadoop client it needs at runtime
HADOOP_VERSION ?= 3.3.6
MAVEN_CENTRAL  := https://repo1.maven.org/maven2
PARQUET_JARS := $(FLINK_HOME)/lib/flink-sql-parquet-$(FLINK_VERSION).jar \
	$(FLINK_HOME)/lib/hadoop-client-api-$(HADOOP_VERSION).jar \
	$(FLINK_HOME)/lib/hadoop-client-runtime-$(HADOOP_VERSION).jar
flink-parquet: $(PARQUET_JARS)
	@echo "Parquet format installed in $(FLINK_HOME)/lib (restart Flink to load it)"

$(FLINK_HOME)/lib/flink-sql-parquet-%.jar: | $(FLINK_HOME)/bin/flink
	$(call fetch-jar,org/apache/flink/flink-sql-parquet/$*,$(notdir $@),$@)

$(FLINK_HOME)/lib/hadoop-client-%-$(HADOOP_VERSION).jar: | $(FLINK_HOME)/bin/flink
	$(call fetch-jar,org/apache/hadoop/hadoop-client-$*/$(HADOOP_VERSION),$(notdir $@),$@)

# fetch-jar <maven dir> <file> <dest>: download from Maven Central, verify sha1
define fetch-jar
	curl -fL --retry 3 -o $(3).tmp $(MAVEN_CENTRAL)/$(1)/$(2)
	echo "$$(curl -fsSL $(MAVEN_CENTRAL)/$(1)/$(2).sha1 | cut -c1-40)  $(3).tmp" | sha1sum -c -
	mv $(3).tmp $(3)
endef

## Build the Kinesis SQL connector from flink-connector-aws@$(AWS_CONNECTOR_COMMIT)
## against Flink $(FLINK_VERSION) and install it into $(FLINK_HOME)/lib
flink-kinesis-connector: $(KINESIS_JAR)

$(KINESIS_JAR): $(FLINK_HOME)/bin/flink $(AWS_CONNECTOR_SRC)/.commit-$(AWS_CONNECTOR_COMMIT)
	@mkdir -p $(FLINK_DIR)/.m2
	$(MVN) clean package -DskipTests -Dflink.version=$(FLINK_VERSION) \
		-pl $(KINESIS_MODULE) -am
	cp $$(ls $(AWS_CONNECTOR_SRC)/$(KINESIS_MODULE)/target/flink-sql-connector-aws-kinesis-streams-*.jar \
		| grep -vE -- '-(sources|tests|test-sources)\.jar$$' | head -1) $@
	@echo "Kinesis connector installed at $@"

$(AWS_CONNECTOR_SRC)/.commit-$(AWS_CONNECTOR_COMMIT):
	@if [ ! -d $(AWS_CONNECTOR_SRC)/.git ]; then git init -q $(AWS_CONNECTOR_SRC) \
		&& git -C $(AWS_CONNECTOR_SRC) remote add origin $(AWS_CONNECTOR_REPO); fi
	git -C $(AWS_CONNECTOR_SRC) fetch --depth 1 origin $(AWS_CONNECTOR_COMMIT)
	git -C $(AWS_CONNECTOR_SRC) checkout -q --force FETCH_HEAD
	@rm -f $(AWS_CONNECTOR_SRC)/.commit-*
	@touch $@

## Stop and remove all LocalStack containers
down:
	$(COMPOSE) --profile kinesis down
