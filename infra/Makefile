# Terraform for the stream, its EFO consumers and the bucket. Where they're created
# depends on TARGET (see env/). For TARGET=local, LocalStack must be running:
# `make -C ../local-run up`, or use the top-level tf-* targets, which start it.

include ../common.mk

TF_IMAGE ?= hashicorp/terraform:1.17.2

# TF_WORKSPACE keeps each target's state separate (created by `init` if needed)
TF := $(DOCKER_RUN) --network host $(TF_DOCKER_FLAGS) $(AWS_CREDENTIALS_DOCKER) \
	-v $(ROOT)/infra:/work -w /work -e HOME=/work/.terraform \
	-e TF_WORKSPACE=$(TF_WORKSPACE_NAME) \
	-e TF_VAR_endpoint=$(AWS_ENDPOINT) \
	-e TF_VAR_force_destroy=$(TF_FORCE_DESTROY) \
	-e TF_VAR_aws_region=$(AWS_REGION) \
	-e TF_VAR_stream_name=$(STREAM_NAME) \
	-e TF_VAR_raw_consumer_name=$(RAW_CONSUMER_NAME) \
	-e TF_VAR_agg_consumer_name=$(AGG_CONSUMER_NAME) \
	-e TF_VAR_shard_count=$(SHARD_COUNT) \
	-e TF_VAR_s3_bucket=$(S3_BUCKET) \
	$(TF_IMAGE)

##@ Terraform

.PHONY: init plan apply destroy output tf clean

init: ## terraform init
	$(TF) init

plan: init ## terraform plan
	$(TF) plan

apply: init ## terraform apply
	$(TF) apply $(TF_APPLY_FLAGS)

destroy: init ## terraform destroy
	$(TF) destroy $(TF_APPLY_FLAGS)

output: ## Print one output: make output NAME=stream_arn
	@$(TF) output -raw $(NAME)

tf: ## Run any terraform command: make tf ARGS="state list"
	$(TF) $(ARGS)

# Only the LocalStack target's state (the `default` workspace, see env/local.mk):
# the aws workspace's, in terraform.tfstate.d/aws/, tracks real resources and stays
clean: ## Remove the LocalStack target's Terraform state
	rm -f $(ROOT)/infra/terraform.tfstate $(ROOT)/infra/terraform.tfstate.backup
