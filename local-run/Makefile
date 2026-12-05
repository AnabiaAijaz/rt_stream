# LocalStack (Kinesis + S3) for running the pipeline locally, plus test-data
# helpers. `put`, `generate-data` and `read-s3` work against any TARGET (they
# use its AWS settings); they only start LocalStack when the target uses it.

include ../common.mk

COMPOSE := docker compose

# How far back (seconds) random records' timestamps go, i.e. how out of order
# they arrive. Keep it within the agg job's watermark delay (1 minute), or the
# job drops the late ones.
MAX_DELAY ?= 60

# Puts N random records: gen_records.py prints one put-records batch per line
PUT_RANDOM = python3 -I $(ROOT)/scripts/gen_records.py $(N) $(STREAM_NAME) $(MAX_DELAY) \
	| while read -r batch; do \
		failed=$$($(AWS_CLI) kinesis put-records --cli-input-json "$$batch" \
			--query FailedRecordCount --output text </dev/null) || exit 1; \
		[ "$$failed" = 0 ] || { echo "failed records: $$failed" >&2; exit 1; }; \
	done

# The Flink jobs' Paimon tables (in the warehouse's PAIMON_DATABASE),
# exported here to read them
S3_TABLES := page_views page_views_agg

# TABLE=<one of S3_TABLES> limits s3-download and read-s3 to that table
TABLES := $(or $(TABLE),$(S3_TABLES))
ifneq ($(filter-out $(S3_TABLES),$(TABLES)),)
$(error Unknown TABLE '$(TABLE)'; expected one of: $(S3_TABLES))
endif
S3_LOCAL  := $(ROOT)/local-run/build/s3

# Exports Paimon tables to $(S3_LOCAL)/<table>.parquet (scripts/export_paimon.py),
# in an image with pypaimon (local-run/Dockerfile)
EXPORT_IMAGE := rt-stream-paimon-export
EXPORT_PAIMON = $(DOCKER_RUN) --network host $(AWS_CREDENTIALS_DOCKER) -e HOME=/tmp -e AWS_REGION \
	-v $(ROOT)/scripts:/scripts:ro -v $(S3_LOCAL):/data $(EXPORT_IMAGE) \
	python -I /scripts/export_paimon.py s3://$(S3_BUCKET)/$(PAIMON_PREFIX) $(PAIMON_DATABASE) /data

# Reads the local mirror (mounted read-only at /data); SQL comes on stdin
DUCKDB_IMAGE ?= duckdb/duckdb:2.0.1
DUCKDB := $(DOCKER_RUN) -i -e HOME=/tmp -v $(S3_LOCAL):/data:ro $(DUCKDB_IMAGE)

# How DuckDB reads each exported table. page_views holds the records as they
# were put, as bytes (data): they're parsed here, and the ones that aren't JSON
# objects are skipped, but stay in the table.
PAGE_VIEW_JSON := {"user_id": "BIGINT", "postcode": "VARCHAR", "webpage": "VARCHAR", "timestamp": "BIGINT"}
VIEW_page_views = SELECT r.*, dt, to_timestamp(r."timestamp") AS event_time FROM ( \
	SELECT json_transform(record, '$(PAGE_VIEW_JSON)') AS r, dt \
	FROM (SELECT decode(data) AS record, dt FROM read_parquet('/data/page_views.parquet')) \
	WHERE CASE WHEN json_valid(record) THEN json_type(record) = 'OBJECT' ELSE false END)
VIEW_page_views_agg = SELECT * FROM read_parquet('/data/page_views_agg.parquet')

# read-s3's default queries, one set per table
READ_page_views = \
	SELECT dt, count(*) AS records FROM page_views GROUP BY dt ORDER BY dt; \
	SELECT * FROM page_views ORDER BY event_time DESC LIMIT $(LIMIT);
READ_page_views_agg = \
	SELECT dt, count(*) AS windows, sum(pageviews) AS pageviews FROM page_views_agg GROUP BY dt ORDER BY dt; \
	SELECT * FROM page_views_agg ORDER BY window_start DESC, postcode LIMIT $(LIMIT);

# Read from the environment, so quotes in them need no escaping for make or the shell
export SQL $(S3_TABLES:%=VIEW_%)

##@ LocalStack (local-run/)

.PHONY: localstack-up put generate-data s3-download read-s3 localstack-down localstack-clean

localstack-up: ## Start LocalStack (Kinesis + S3) and wait until it's healthy
	$(COMPOSE) up -d --wait localstack

put: $(LOCALSTACK) ## Put one record: DATA='{...}' (any text, e.g. malformed JSON)
	$(if $(DATA),,$(error put needs DATA='...'; generate-data ROUNDS=1 puts random records))
	$(AWS_CLI) kinesis put-record --stream-name $(STREAM_NAME) --partition-key test \
		--data '$(DATA)'

# ROUNDS=0 keeps going until Ctrl-C
generate-data: N ?= 10
generate-data: INTERVAL ?= 5
generate-data: ROUNDS ?= 0
generate-data: $(LOCALSTACK) ## Put N records (up to MAX_DELAY=60 s old) every INTERVAL s (N=10, INTERVAL=5) until Ctrl-C, or ROUNDS times
	@echo "Putting $(N) records every $(INTERVAL)s on $(STREAM_NAME) (TARGET=$(TARGET)); Ctrl-C to stop"
	@i=0; while [ $(ROUNDS) -eq 0 ] || [ $$i -lt $(ROUNDS) ]; do \
		$(PUT_RANDOM) || exit 1; \
		i=$$((i + 1)); echo "$$(date +%T) round $$i: put $(N) records"; \
		[ $(ROUNDS) -ne 0 ] && [ $$i -ge $(ROUNDS) ] || sleep $(INTERVAL); \
	done

# Each table is exported whole, as of its latest Paimon snapshot. The export
# folder is created first: Docker would create a missing mount as root.
s3-download: $(LOCALSTACK) ## Export the jobs' Paimon tables from S3 to local-run/build/s3/<table>.parquet (TABLE=all)
	@docker build -q -t $(EXPORT_IMAGE) $(ROOT)/local-run >/dev/null
	@mkdir -p $(S3_LOCAL)
	@$(EXPORT_PAIMON) $(TABLES)

# Each table is a DuckDB view over its export (VIEW_<table>)
read-s3: LIMIT ?= 10
read-s3: s3-download ## Show the jobs' S3 output: latest LIMIT=10 rows of TABLE=page_views|page_views_agg (default both), or SQL='...'
	@{ \
		$(foreach t,$(TABLES), \
			if [ -f $(S3_LOCAL)/$(t).parquet ]; then \
				echo "CREATE VIEW $(t) AS $${VIEW_$(t)};"; \
				[ -n "$$SQL" ] || printf '%s\n' ".print == $(t)" "$(READ_$(t))"; \
			else \
				[ -n "$$SQL" ] || echo ".print == $(t): no table yet"; \
			fi;) \
		[ -z "$$SQL" ] || printf '%s\n' "$$SQL"; \
	} | $(DUCKDB)

localstack-down: ## Stop and remove the LocalStack container
	$(COMPOSE) down

# LocalStack keeps nothing once stopped
localstack-clean: localstack-down ## Stop LocalStack and remove the table exports (local-run/build/) and the export image
	rm -rf $(ROOT)/local-run/build
	docker image rm -f $(EXPORT_IMAGE)
