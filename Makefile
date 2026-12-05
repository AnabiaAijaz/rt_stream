# rt-stream: local Kinesis + S3 (LocalStack), Terraform infra and two Flink SQL
# jobs (raw records and per-postcode aggregates), each with its own EFO consumer.
#
# Each folder owns its own Makefile, targets and dependencies (e.g. tf-apply
# starts LocalStack, flink-run writes the SQL and starts Flink). This file just
# runs each target in its folder; `make -C <folder> <target>` does the same:
#   local-run/  LocalStack and test data
#   infra/      Terraform
#   app/        Flink image and jobs
#   tests/      Integration tests
#
# TARGET picks where it all runs (settings in env/): `local` (LocalStack, the
# default) or `aws` (a real account), e.g. `make tf-plan TARGET=aws S3_BUCKET=...`.

include common.mk

LOCAL_RUN_TARGETS := localstack-up put generate-data s3-download read-s3 \
	localstack-down localstack-clean
INFRA_TARGETS := tf-init tf-plan tf-apply tf-destroy tf-output tf tf-clean
APP_TARGETS   := flink-image flink-sql flink-run flink-run-raw flink-run-agg \
	flink-start flink-stop flink-restart flink-logs flink-clean
TESTS_TARGETS := test test-clean

.PHONY: $(LOCAL_RUN_TARGETS) $(INFRA_TARGETS) $(APP_TARGETS) $(TESTS_TARGETS) clean

$(LOCAL_RUN_TARGETS): ; $(MAKE) -C local-run $@
$(INFRA_TARGETS):     ; $(MAKE) -C infra $@
$(APP_TARGETS):       ; $(MAKE) -C app $@
$(TESTS_TARGETS):     ; $(MAKE) -C tests $@

# `make help` lists the folders' targets, then this file's
HELP_FILES := local-run/Makefile infra/Makefile app/Makefile tests/Makefile $(MAKEFILE_LIST)

##@ Everything

# Local only, whatever the TARGET: AWS resources and their Terraform state stay
# (use tf-destroy for them). LocalStack's state goes with LocalStack's data.
# Flink goes first: it shares LocalStack's network.
clean: ## Stop and remove Flink, LocalStack (and their data, Terraform state included) and the images and files the project built
	$(MAKE) flink-clean localstack-clean tf-clean test-clean
	@echo "Cleaned up. Start again with: make tf-apply flink-run"
