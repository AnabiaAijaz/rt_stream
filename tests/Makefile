# Integration tests for the Flink jobs (tests/test_pipeline.py), run against the
# pipeline as deployed: Terraform's stream and bucket (on
# LocalStack or AWS, per TARGET) and both jobs running (make flink-run).
# They run in a container with pytest, boto3 and pypaimon (tests/Dockerfile).

include ../common.mk

TESTS_IMAGE := rt-stream-tests

# Host network: LocalStack and Flink's REST API are on localhost (the
# latter with the basic-auth credentials from common.mk). The tests are
# mounted read-only, and nothing (bytecode, pytest cache) is written next to them.
PYTEST := $(DOCKER_RUN) --network host $(AWS_CREDENTIALS_DOCKER) -e HOME=/tmp \
	-e AWS_REGION -e STREAM_NAME \
	-e S3_BUCKET=$(S3_BUCKET) -e PAIMON_PREFIX=$(PAIMON_PREFIX) -e PAIMON_DATABASE=$(PAIMON_DATABASE) -e FLINK_REST=$(FLINK_REST) \
	-e FLINK_REST_USER -e FLINK_REST_PASSWORD \
	-e PYTHONDONTWRITEBYTECODE=1 -v $(ROOT)/tests:/tests:ro -w /tests \
	$(TESTS_IMAGE) python -m pytest -p no:cacheprovider -v

##@ Tests (tests/)

.PHONY: test test-clean

test: ## Integration tests against the deployed stream and the running jobs (~1 min; ARGS='-k raw')
	docker build -q -t $(TESTS_IMAGE) $(ROOT)/tests >/dev/null
	$(PYTEST) $(ARGS)

test-clean: ## Remove the tests' image
	docker image rm -f $(TESTS_IMAGE)
