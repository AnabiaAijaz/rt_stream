# LocalStack (Kinesis + S3) for running the pipeline locally, plus test-data
# helpers. `s3`, `put`, `generate` and `read-s3` work against any TARGET (they
# use its AWS_CLI); they only start LocalStack when the target uses it.

include ../common.mk

COMPOSE := docker compose

# `up` when the target runs on LocalStack, nothing otherwise
NEEDS_UP := $(if $(USES_LOCALSTACK),up)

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

# What the Flink jobs write (folders in the bucket), mirrored here to read them
S3_TABLES := page_views page_views_agg

# TABLE=<one of S3_TABLES> limits s3-download and read-s3 to that table
TABLES := $(or $(TABLE),$(S3_TABLES))
ifneq ($(filter-out $(S3_TABLES),$(TABLES)),)
$(error Unknown TABLE '$(TABLE)'; expected one of: $(S3_TABLES))
endif
S3_LOCAL  := $(ROOT)/local-run/build/s3

# Reads the local mirror (mounted read-only at /data); SQL comes on stdin
DUCKDB_IMAGE ?= duckdb/duckdb:2.0.1
DUCKDB := $(DOCKER_RUN) -i -e HOME=/tmp -v $(S3_LOCAL):/data:ro $(DUCKDB_IMAGE)

# How DuckDB reads each table's part files (dt comes from the folder names).
# page_views holds the records as they were put, one per line: lines that
# aren't valid JSON are skipped here, but stay in the files.
FILES_page_views = read_json('/data/page_views/*/part-*', format = 'newline_delimited', \
	ignore_errors = true, hive_partitioning = true)
FILES_page_views_agg = read_parquet('/data/page_views_agg/*/part-*', hive_partitioning = true)
VIEW_page_views = SELECT *, to_timestamp("timestamp") AS event_time FROM $(FILES_page_views)
VIEW_page_views_agg = SELECT * FROM $(FILES_page_views_agg)

# read-s3's default queries, one set per table
READ_page_views = \
	SELECT dt, count(*) AS records FROM page_views GROUP BY dt ORDER BY dt; \
	SELECT * FROM page_views ORDER BY event_time DESC LIMIT $(LIMIT);
READ_page_views_agg = \
	SELECT dt, count(*) AS windows, sum(pageviews) AS pageviews FROM page_views_agg GROUP BY dt ORDER BY dt; \
	SELECT * FROM page_views_agg ORDER BY window_start DESC, postcode LIMIT $(LIMIT);

# Read from the environment, so quotes in it need no escaping for make
export SQL

##@ LocalStack

.PHONY: up s3 put generate s3-download read-s3 down clean

up: ## Start LocalStack and wait until it's healthy
	$(COMPOSE) up -d --wait localstack

s3: $(NEEDS_UP) ## Create the S3 bucket
	@$(AWS_CLI) s3api head-bucket --bucket $(S3_BUCKET) >/dev/null 2>&1 \
		|| $(AWS_CLI) s3 mb s3://$(S3_BUCKET)
	@echo "S3 bucket ready: s3://$(S3_BUCKET) (TARGET=$(TARGET))"

put: N ?= 10
put: $(NEEDS_UP) ## Put N random records (N=10, up to MAX_DELAY=60 s old), or one record with DATA='{...}'
ifdef DATA
	$(AWS_CLI) kinesis put-record --stream-name $(STREAM_NAME) --partition-key test \
		--data '$(DATA)'
else
	@$(PUT_RANDOM)
	@echo "Put $(N) random records on $(STREAM_NAME) (TARGET=$(TARGET))"
endif

# ROUNDS=0 keeps going until Ctrl-C
generate: N ?= 10
generate: INTERVAL ?= 5
generate: ROUNDS ?= 0
generate: $(NEEDS_UP) ## Put N random records every INTERVAL seconds (N=10, INTERVAL=5, MAX_DELAY=60; ROUNDS=0 = until Ctrl-C)
	@echo "Putting $(N) records every $(INTERVAL)s on $(STREAM_NAME) (TARGET=$(TARGET)); Ctrl-C to stop"
	@i=0; while [ $(ROUNDS) -eq 0 ] || [ $$i -lt $(ROUNDS) ]; do \
		$(PUT_RANDOM) || exit 1; \
		i=$$((i + 1)); echo "$$(date +%T) round $$i: put $(N) records"; \
		[ $(ROUNDS) -ne 0 ] && [ $$i -ge $(ROUNDS) ] || sleep $(INTERVAL); \
	done

# Part files are never changed once committed, so only new ones are downloaded;
# local files whose object is gone (e.g. after tf-destroy) are removed
s3-download: $(NEEDS_UP) ## Mirror the jobs' output files from S3 into local-run/build/s3/ (TABLE=all)
	@for t in $(TABLES); do \
		mkdir -p $(S3_LOCAL)/$$t; \
		listing=$$($(AWS_CLI) s3api list-objects-v2 --bucket $(S3_BUCKET) --prefix $$t/ \
			--query 'Contents[].Key' --output text </dev/null) || exit 1; \
		keys=$$(printf '%s\n' $$listing | grep '/part-'); \
		find $(S3_LOCAL)/$$t -type f | while read -r f; do \
			printf '%s\n' "$$keys" | grep -qxF "$${f#$(S3_LOCAL)/}" || rm -f "$$f"; \
		done; \
		find $(S3_LOCAL)/$$t -mindepth 1 -type d -empty -delete; \
		new=0; \
		for k in $$keys; do \
			[ -f $(S3_LOCAL)/$$k ] && continue; \
			mkdir -p $$(dirname $(S3_LOCAL)/$$k); \
			$(AWS_CLI) s3 cp s3://$(S3_BUCKET)/$$k - </dev/null > $(S3_LOCAL)/$$k.tmp || exit 1; \
			mv $(S3_LOCAL)/$$k.tmp $(S3_LOCAL)/$$k; \
			new=$$((new + 1)); \
		done; \
		echo "s3://$(S3_BUCKET)/$$t: $$(printf '%s\n' "$$keys" | grep -c .) file(s), $$new new"; \
	done

# Each table is a DuckDB view over its files (VIEW_<table>)
read-s3: LIMIT ?= 10
read-s3: s3-download ## Show the latest LIMIT=10 rows of TABLE (default: all), or run SQL='...'
	@{ \
		$(foreach t,$(TABLES), \
			if ls $(S3_LOCAL)/$(t)/*/part-* >/dev/null 2>&1; then \
				echo "CREATE VIEW $(t) AS $(VIEW_$(t));"; \
				[ -n "$$SQL" ] || printf '%s\n' ".print == $(t)" "$(READ_$(t))"; \
			else \
				[ -n "$$SQL" ] || echo ".print == $(t): no files yet"; \
			fi;) \
		[ -z "$$SQL" ] || printf '%s\n' "$$SQL"; \
	} | $(DUCKDB)

down: ## Stop and remove all LocalStack containers
	$(COMPOSE) --profile kinesis down

# LocalStack keeps nothing once stopped; the debug consumer's image is the one
# compose built (pulled images such as LocalStack's own are kept)
clean: ## Stop LocalStack, remove the debug consumer's image and the S3 mirror (build/)
	$(COMPOSE) --profile kinesis down --rmi local
	rm -rf $(ROOT)/local-run/build
