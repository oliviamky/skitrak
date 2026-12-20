#!/usr/bin/env bash
# Creates (or reuses) the Application Load Balancer in front of the ingest servers listed in
# cluster.local.env (EC1_IP, EC3_IP, EC8_IP, EC9_IP). Safe to re-run: every resource is looked up
# by name first. It never deletes anything.
#
# Settings follow Assignment 2 Part 3:
#   * sticky sessions (lb_cookie, 3600 s)
#   * health check /ski-servlet/health every 30 s, timeout 5 s, 2 healthy / 3 unhealthy
#   * idle timeout 120 s (> 60 s)
# Needs the AWS CLI with permission to create ELB and security-group resources
# (for example AWS_PROFILE=skitrak, or run it in CloudShell).
#
# Usage:  ./setup-alb.sh            create or reuse, print the ALB address
#         DRY_RUN=true ./setup-alb.sh   only print what it found and would do
set -euo pipefail

# CloudShell version of setup-alb.sh: no repo needed. The values below are copied from cluster.local.env;
# if an instance was stopped/started its public IP changed, so update SERVERS / EC7_IP first.
SERVERS=(3.147.71.73 18.225.213.105)   # ingest 1 and ingest 2 (public IPs)
EC7_IP=18.225.184.226                  # load-test client (allowed on the ALB security group)

REGION="${AWS_REGION:-us-east-2}"
ALB_NAME="${ALB_NAME:-skitrak-alb}"
TG_NAME="${TG_NAME:-skitrak-ingest-tg}"
ALB_SG_NAME="${ALB_SG_NAME:-skitrak-alb-sg}"
HEALTH_PATH="${HEALTH_PATH:-/ski-servlet/health}"
INGEST_PORT="${INGEST_PORT:-8080}"
IDLE_TIMEOUT="${IDLE_TIMEOUT:-120}"
STICKY_SECONDS="${STICKY_SECONDS:-3600}"
DRY_RUN="${DRY_RUN:-false}"
# Who may reach the ALB on port 80 besides the ingest security group. The load-test client
# reaches the public ALB address through its public IP, so allow that IP explicitly.
EXTRA_CIDRS="${EXTRA_CIDRS:-${EC7_IP:+$EC7_IP/32}}"

aws_() { aws --region "$REGION" "$@"; }
say() { printf '%s\n' "$*"; }
need() { [[ $DRY_RUN == true ]] && { say "[dry-run] would: $*"; return 1; } || return 0; }

[[ ${#SERVERS[@]} -ge 1 ]] || { echo "No ingest IPs configured (EC1_IP ...)" >&2; exit 2; }
say "Region: $REGION | ingest IPs: ${SERVERS[*]}"
aws_ sts get-caller-identity --query Account --output text >/dev/null ||
    { echo "AWS CLI is not logged in (try: export AWS_PROFILE=skitrak)" >&2; exit 2; }

# 1. Instances, VPC, security group and subnets (one subnet per availability zone).
INSTANCE_IDS=(); SUBNETS=(); SEEN_AZS=" "   # plain string: works with macOS bash 3.2
INGEST_SG=''; VPC_ID=''
for ip in "${SERVERS[@]}"; do
    row=$(aws_ ec2 describe-instances --filters "Name=ip-address,Values=$ip" "Name=instance-state-name,Values=running" \
        --query 'Reservations[0].Instances[0].[InstanceId,VpcId,SubnetId,SecurityGroups[0].GroupId,Placement.AvailabilityZone]' --output text)
    read -r id vpc subnet sg az <<< "$row"
    [[ -n ${id:-} && $id != None ]] || { echo "No running instance with public IP $ip" >&2; exit 2; }
    INSTANCE_IDS+=("$id"); VPC_ID=$vpc; INGEST_SG=${INGEST_SG:-$sg}
    if [[ $SEEN_AZS != *" $az "* ]]; then SEEN_AZS+="$az "; SUBNETS+=("$subnet"); fi
    say "  ingest $ip -> $id ($az, $subnet)"
done
if (( ${#SUBNETS[@]} < 2 )); then   # an ALB needs two availability zones
    extra=$(aws_ ec2 describe-subnets --filters "Name=vpc-id,Values=$VPC_ID" "Name=default-for-az,Values=true" \
        --query 'Subnets[].[SubnetId,AvailabilityZone]' --output text | awk -v taken="$SEEN_AZS" 'BEGIN{n=split(taken,a," ")} {for(i=1;i<=n;i++) if($2==a[i]) next; print $1; exit}')
    [[ -n $extra ]] || { echo "Could not find a subnet in a second availability zone" >&2; exit 2; }
    SUBNETS+=("$extra")
fi
say "VPC $VPC_ID | ingest SG $INGEST_SG | ALB subnets ${SUBNETS[*]}"

# 2. ALB security group (port 80 in from the ingest SG and EXTRA_CIDRS).
ALB_SG=$(aws_ ec2 describe-security-groups --filters "Name=group-name,Values=$ALB_SG_NAME" "Name=vpc-id,Values=$VPC_ID" \
    --query 'SecurityGroups[0].GroupId' --output text)
if [[ $ALB_SG == None ]]; then
    if need "create security group $ALB_SG_NAME"; then
        ALB_SG=$(aws_ ec2 create-security-group --group-name "$ALB_SG_NAME" --description 'skitrak ALB' --vpc-id "$VPC_ID" --query GroupId --output text)
        say "Created security group $ALB_SG"
    fi
else
    say "Reusing security group $ALB_SG"
fi
allow() {   # allow <group> <port> <source-args...>; an existing rule is not an error
    local group=$1 port=$2; shift 2
    aws_ ec2 authorize-security-group-ingress --group-id "$group" --protocol tcp --port "$port" "$@" >/dev/null 2>&1 || true
}
if [[ $ALB_SG != None ]] && need "open port 80 on $ALB_SG and $INGEST_PORT on $INGEST_SG"; then
    allow "$ALB_SG" 80 --source-group "$INGEST_SG"
    for cidr in $EXTRA_CIDRS; do allow "$ALB_SG" 80 --cidr "$cidr"; done
    allow "$INGEST_SG" "$INGEST_PORT" --source-group "$ALB_SG"
fi

# 3. Target group with the health check and sticky sessions.
TG=$(aws_ elbv2 describe-target-groups --names "$TG_NAME" --query 'TargetGroups[0].TargetGroupArn' --output text 2>/dev/null || true)
if [[ -z $TG || $TG == None ]]; then
    if need "create target group $TG_NAME"; then
        TG=$(aws_ elbv2 create-target-group --name "$TG_NAME" --protocol HTTP --port "$INGEST_PORT" --vpc-id "$VPC_ID" --target-type instance \
            --health-check-protocol HTTP --health-check-path "$HEALTH_PATH" --health-check-interval-seconds 30 \
            --health-check-timeout-seconds 5 --healthy-threshold-count 2 --unhealthy-threshold-count 3 \
            --matcher HttpCode=200 --query 'TargetGroups[0].TargetGroupArn' --output text)
        say "Created target group $TG"
    fi
else
    say "Reusing target group $TG"
fi
if [[ -n ${TG:-} && $TG != None ]] && need "set stickiness and register targets"; then
    aws_ elbv2 modify-target-group-attributes --target-group-arn "$TG" --attributes \
        Key=stickiness.enabled,Value=true Key=stickiness.type,Value=lb_cookie \
        Key=stickiness.lb_cookie.duration_seconds,Value="$STICKY_SECONDS" >/dev/null
    aws_ elbv2 register-targets --target-group-arn "$TG" --targets "${INSTANCE_IDS[@]/#/Id=}" >/dev/null
    say "Registered: ${INSTANCE_IDS[*]}"
fi

# 4. The load balancer and its HTTP:80 listener.
ALB=$(aws_ elbv2 describe-load-balancers --names "$ALB_NAME" --query 'LoadBalancers[0].LoadBalancerArn' --output text 2>/dev/null || true)
if [[ -z $ALB || $ALB == None ]]; then
    if need "create load balancer $ALB_NAME"; then
        ALB=$(aws_ elbv2 create-load-balancer --name "$ALB_NAME" --type application --scheme internet-facing \
            --subnets "${SUBNETS[@]}" --security-groups "$ALB_SG" --query 'LoadBalancers[0].LoadBalancerArn' --output text)
        say "Created load balancer $ALB"
    fi
else
    say "Reusing load balancer $ALB"
fi
if [[ -n ${ALB:-} && $ALB != None ]] && need "set idle timeout and listener"; then
    aws_ elbv2 modify-load-balancer-attributes --load-balancer-arn "$ALB" \
        --attributes Key=idle_timeout.timeout_seconds,Value="$IDLE_TIMEOUT" >/dev/null
    listeners=$(aws_ elbv2 describe-listeners --load-balancer-arn "$ALB" --query 'Listeners[?Port==`80`].ListenerArn' --output text)
    [[ -n $listeners ]] || aws_ elbv2 create-listener --load-balancer-arn "$ALB" --protocol HTTP --port 80 \
        --default-actions "Type=forward,TargetGroupArn=$TG" >/dev/null
    aws_ elbv2 wait load-balancer-available --load-balancer-arns "$ALB"
    DNS=$(aws_ elbv2 describe-load-balancers --load-balancer-arns "$ALB" --query 'LoadBalancers[0].DNSName' --output text)
    say ''
    say "ALB ready: $DNS"
    say "Put this line in cluster.local.env (uncommented):  ALB_HOST=$DNS"
    say "Target health:"
    aws_ elbv2 describe-target-health --target-group-arn "$TG" --query 'TargetHealthDescriptions[].[Target.Id,TargetHealth.State]' --output table
fi
