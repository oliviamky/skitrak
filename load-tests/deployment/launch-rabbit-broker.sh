#!/usr/bin/env bash
# Launches ONE more RabbitMQ broker EC2 instance as a copy of the existing broker (EC4):
# same instance type, subnet, security groups, key pair and base image. It only installs nothing,
# changes nothing else, and NEVER terminates anything. The new instance bills like EC4 until you stop it.
#
# Needs the AWS CLI with ec2:Describe*/RunInstances/CreateTags (AWS_PROFILE=skitrak, or run in CloudShell).
#
# Usage:  ./launch-rabbit-broker.sh 2          # create broker 2 (prints EC10_IP / RABBIT2_PRIVATE_IP lines)
#         ./launch-rabbit-broker.sh 3          # create broker 3 (EC11_IP / RABBIT3_PRIVATE_IP)
#         DRY_RUN=true ./launch-rabbit-broker.sh 2   # show what would be launched, create nothing
# Afterwards: paste the printed lines into cluster.local.env, then run ./shard-rabbit.sh
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/cluster.env"

N="${1:-}"
[[ $N == 2 || $N == 3 ]] || { echo "Usage: $0 <2|3>  (broker number; broker 1 is the existing EC4)" >&2; exit 2; }
REGION="${AWS_REGION:-us-east-2}"
DRY_RUN="${DRY_RUN:-false}"
NAME="skitrak-rabbit-$N"
aws_() { aws --region "$REGION" "$@"; }

# 1. Find the existing broker (EC4) by its public IP and read its settings.
read -r SRC_ID TYPE SUBNET KEY AMI < <(aws_ ec2 describe-instances --filters "Name=ip-address,Values=$EC4_IP" \
    --query 'Reservations[0].Instances[0].[InstanceId,InstanceType,SubnetId,KeyName,ImageId]' --output text)
[[ -n ${SRC_ID:-} && $SRC_ID != None ]] || { echo "Cannot find an instance with public IP $EC4_IP in $REGION" >&2; exit 1; }
SGS=$(aws_ ec2 describe-instances --instance-ids "$SRC_ID" \
    --query 'Reservations[0].Instances[0].SecurityGroups[].GroupId' --output text)
VOLUME_GB=$(aws_ ec2 describe-volumes --filters "Name=attachment.instance-id,Values=$SRC_ID" \
    --query 'Volumes[0].Size' --output text)
echo "Copying settings of $SRC_ID: type=$TYPE subnet=$SUBNET key=$KEY ami=$AMI sg=[$SGS] disk=${VOLUME_GB}GB"

# 2. Do not create a second one with the same name.
EXISTING=$(aws_ ec2 describe-instances --filters "Name=tag:Name,Values=$NAME" "Name=instance-state-name,Values=pending,running,stopped" \
    --query 'Reservations[].Instances[].InstanceId' --output text)
if [[ -n $EXISTING ]]; then
    echo "An instance named $NAME already exists: $EXISTING (not creating another)."
    NEW_ID=${EXISTING%%[[:space:]]*}
elif [[ $DRY_RUN == true ]]; then
    echo "DRY_RUN: would launch 1 x $TYPE named $NAME. Nothing created."
    exit 0
else
    # shellcheck disable=SC2086   # $SGS is a space separated list of ids
    NEW_ID=$(aws_ ec2 run-instances --image-id "$AMI" --instance-type "$TYPE" --key-name "$KEY" \
        --subnet-id "$SUBNET" --security-group-ids $SGS \
        --block-device-mappings "DeviceName=/dev/xvda,Ebs={VolumeSize=$VOLUME_GB,VolumeType=gp3}" \
        --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=$NAME}]" \
        --query 'Instances[0].InstanceId' --output text)
    echo "Launched $NEW_ID, waiting until it is running..."
fi
aws_ ec2 wait instance-running --instance-ids "$NEW_ID"
read -r PUBLIC PRIVATE < <(aws_ ec2 describe-instances --instance-ids "$NEW_ID" \
    --query 'Reservations[0].Instances[0].[PublicIpAddress,PrivateIpAddress]' --output text)

SLOT=$((N + 8))   # broker 2 -> EC10, broker 3 -> EC11
cat <<OUT

Add these two lines to load-tests/deployment/cluster.local.env:
EC${SLOT}_IP=$PUBLIC
RABBIT${N}_PRIVATE_IP=$PRIVATE

Notes:
  * The public IP changes when the instance is stopped/started (same as your other instances).
  * The security group is copied from EC4, so port 5672 and 15692 from your ingest/consumer is already allowed
    only if EC4's group allows its own members; check this if ingest cannot connect.
Next: ./ssh-all.sh   then   ./shard-rabbit.sh
OUT
