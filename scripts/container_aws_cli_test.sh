#!/usr/bin/env bash
# Validate EC2 model/argument compatibility offline; never makes an AWS request.
set -euo pipefail
image="${1:?usage: container_aws_cli_test.sh RUNTIME_IMAGE}"
docker run --rm --network none --entrypoint bash -i "$image" -euo pipefail <<'EOF'
aws --version
[[ -z "$AWS_PAGER" && "$AWS_CLI_AUTO_PROMPT" == off && "$AWS_DEFAULT_OUTPUT" == json ]]
export AWS_ACCESS_KEY_ID=testing AWS_SECRET_ACCESS_KEY=testing AWS_EC2_METADATA_DISABLED=true AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
aws ec2 create-volume --availability-zone us-east-1a --snapshot-id snap-0123456789abcdef0 \
  --volume-type gp3 --iops 3000 --throughput 125 --size 10 \
  --tag-specifications '[{"ResourceType":"volume","Tags":[{"Key":"Name","Value":"test"}]}]' \
  --output json --generate-cli-skeleton output > /tmp/create-volume.json
jq -e '.VolumeId | type == "string"' /tmp/create-volume.json
aws ec2 describe-volumes --volume-ids vol-0123456789abcdef0 --filters Name=tag:Name,Values=test \
  --query 'Volumes[0].State' --output text --generate-cli-skeleton output
aws ec2 describe-volumes --filters Name=tag:Name,Values=test --output json \
  --generate-cli-skeleton output > /tmp/describe-volumes.json
jq -e '.Volumes | type == "array"' /tmp/describe-volumes.json
aws ec2 delete-volume --volume-id vol-0123456789abcdef0 --generate-cli-skeleton input >/dev/null
aws ec2 create-snapshot --volume-id vol-0123456789abcdef0 --description test \
  --tag-specifications '[{"ResourceType":"snapshot","Tags":[{"Key":"Name","Value":"test"}]}]' \
  --output json --generate-cli-skeleton output > /tmp/create-snapshot.json
jq -e '.SnapshotId | type == "string"' /tmp/create-snapshot.json
aws ec2 wait volume-available --volume-ids vol-0123456789abcdef0 --generate-cli-skeleton input >/dev/null
aws ec2 wait snapshot-completed --snapshot-ids snap-0123456789abcdef0 --generate-cli-skeleton input >/dev/null
EOF
