# Integration tests for the Flink jobs (tests/test_pipeline.py), run against the
# pipeline as deployed: Terraform's stream, EFO consumers and bucket (on
# LocalStack or AWS, per TARGET) and both jobs running (make flink-run).
# They run in a container with pytest, boto3 and pyarrow (tests/Dockerfile).

include ../common.mk

TESTS_IMAGE := rt-stream-tests

# boto3 needs credentials even for LocalStack, which accepts any
TEST_AWS := $(if $(AWS_ENDPOINT), \
	-e AWS_ENDPOINT_URL=$(AWS_ENDPOINT) -e AWS_ACCESS_KEY_ID=test -e AWS_SECRET_ACCESS_KEY=test, \
	$(AWS_CREDENTIALS_DOCKER))

# Host network: LocalStack and Flink's REST API are on localhost. The tests are
# mounted read-only, and nothing (bytecode, pytest cache) is written next to them.
PYTEST := $(DOCKER_RUN) --network host $(TEST_AWS) -e HOME=/tmp \
	-e AWS_REGION -e STREAM_NAME -e RAW_CONSUMER_NAME -e AGG_CONSUMER_NAME \
	-e S3_BUCKET=$(S3_BUCKET) -e FLINK_REST=$(FLINK_REST) \
	-e PYTHONDONTWRITEBYTECODE=1 -v $(ROOT)/tests:/tests:ro -w /tests \
	$(TESTS_IMAGE) python -m pytest -p no:cacheprovider -v

##@ Tests

.PHONY: test clean

test: ## Run the integration tests (~1 min); pass pytest options in ARGS, e.g. ARGS='-k raw'
	docker build -q -t $(TESTS_IMAGE) $(ROOT)/tests >/dev/null
	$(PYTEST) $(ARGS)

clean: ## Remove the tests' image
	docker image rm -f $(TESTS_IMAGE)
