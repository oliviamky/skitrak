#!/usr/bin/env bash
# Deletes ONLY the Application Load Balancer skitrak-alb (this is what bills by the hour).
# It keeps the target group skitrak-ingest-tg and the security group skitrak-alb-sg (both free), so
# alb-create-cloudshell.sh can rebuild the ALB later and reuses them. Ingest instances are not touched.
# Run in CloudShell (account 959864989820, region us-east-2). It asks before deleting.
set -euo pipefail
REGION="${AWS_REGION:-us-east-2}"; NAME="${ALB_NAME:-skitrak-alb}"
ARN=$(aws --region "$REGION" elbv2 describe-load-balancers --names "$NAME" --query 'LoadBalancers[0].LoadBalancerArn' --output text 2>/dev/null || true)
if [[ -z $ARN || $ARN == None ]]; then echo "No load balancer named $NAME in $REGION. Nothing to do."; exit 0; fi
echo "Found: $ARN"
read -r -p "Delete this load balancer? Its DNS name will stop working and will change when recreated. (yes/no) " a
[[ $a == yes ]] || { echo Cancelled.; exit 1; }
aws --region "$REGION" elbv2 delete-load-balancer --load-balancer-arn "$ARN"
aws --region "$REGION" elbv2 wait load-balancers-deleted --load-balancer-arns "$ARN"
echo "Deleted. Billing for the ALB stops. Target group and security group are kept."
