#!/usr/bin/env bash
# Zone-outage drill on the AWS deployment.
#
# Swaps one zone's subnet onto the blackhole network ACL, so every packet in
# or out of that availability zone is dropped (two of the five Raft nodes),
# while the linearizability probe runs on the services instance. Then heals.
#
#   deploy/aws/zone-outage.sh            # cuts zone 0 for 60 s
#   ZONE=1 OUTAGE=120 deploy/aws/zone-outage.sh
#
# Writes bench/results/aws/zone-outage-<zone>/: events, probe history and
# the analysis (write unavailability, linearizability).
set -euo pipefail
cd "$(dirname "$0")"
ZONE=${ZONE:-0}
OUTAGE=${OUTAGE:-60}
[ "$ZONE" = 0 ] || [ "$ZONE" = 1 ] || { echo "ZONE must be 0 or 1 (zone 2 holds the services instance)"; exit 1; }

tf() { terraform output -raw "$1"; }
REGION=$(terraform console <<<'var.region' | tr -d '"')
SVC=$(tf services_public_ip)
PEERS=$(tf store_peers)
SUBNET=$(terraform console <<<"aws_subnet.zone[$ZONE].id" | tr -d '"')
OPEN=$(terraform console <<<'aws_network_acl.open.id' | tr -d '"')
BLACKHOLE=$(terraform console <<<'aws_network_acl.blackhole.id' | tr -d '"')
AZ=$(terraform console <<<"aws_subnet.zone[$ZONE].availability_zone" | tr -d '"')
NAME=zone-outage-$ZONE
OUT=../../bench/results/aws/$NAME
mkdir -p "$OUT"; : > "$OUT/events.txt"
# now_ms prints Unix time in milliseconds. GNU date has %N; macOS date does
# not (it prints a literal "N"), so fall back to gdate, perl, then python3.
now_ms() {
  local t
  t=$(date +%s%3N 2>/dev/null)
  case "$t" in *[!0-9]*|"") ;; *) echo "$t"; return ;; esac
  if command -v gdate >/dev/null 2>&1; then gdate +%s%3N; return; fi
  if command -v perl >/dev/null 2>&1; then perl -MTime::HiRes=time -e 'printf "%d\n", time()*1000'; return; fi
  python3 -c 'import time; print(int(time.time()*1000))'
}
note() { echo "$(now_ms) $*" | tee -a "$OUT/events.txt"; }
ssh_svc() { ssh -o StrictHostKeyChecking=accept-new "ec2-user@$SVC" "$@"; }
assoc() {
  aws ec2 describe-network-acls --region "$REGION" --filters "Name=association.subnet-id,Values=$SUBNET" \
    --query "NetworkAcls[0].Associations[?SubnetId=='$SUBNET'].NetworkAclAssociationId | [0]" --output text
}

DUR=$((OUTAGE + 60))
note "probe starts on the services instance (${DUR}s)"
ssh_svc "cd /opt/streamforge && docker compose -f deploy/compose/docker-compose.yml --profile tools run --rm -T tools \
  probe -store '$PEERS' -duration ${DUR}s -clients 8 -keys 16 -out /results/aws/$NAME/probe" > "$OUT/probe.stdout" 2> "$OUT/probe.stderr" &
PROBE=$!
sleep 20

note "FAULT zone outage: $AZ (zone $ZONE) cut off by network ACL"
aws ec2 replace-network-acl-association --region "$REGION" --association-id "$(assoc)" --network-acl-id "$BLACKHOLE" >/dev/null
sleep "$OUTAGE"
note "heal: $AZ back on the open network ACL"
aws ec2 replace-network-acl-association --region "$REGION" --association-id "$(assoc)" --network-acl-id "$OPEN" >/dev/null

wait "$PROBE" || true
cp "$OUT/events.txt" /tmp/events.txt
scp -q /tmp/events.txt "ec2-user@$SVC:/opt/streamforge/bench/results/aws/$NAME/events.txt"
ssh_svc "cd /opt/streamforge && docker compose -f deploy/compose/docker-compose.yml --profile tools run --rm -T tools probe -analyze /results/aws/$NAME" | tee "$OUT/analysis.txt"
scp -q -r "ec2-user@$SVC:/opt/streamforge/bench/results/aws/$NAME/probe" "$OUT/"
echo "Results in $OUT"
