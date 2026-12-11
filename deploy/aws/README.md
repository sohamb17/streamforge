# StreamForge on AWS: five Raft nodes across three availability zones

Terraform for the multi-AZ deployment and a zone-outage drill. Everything is
torn down with one command, and a budget alarm emails you before spend
surprises you.

```
zone 0 (us-east-2a)   store-1  store-4
zone 1 (us-east-2b)   store-2  store-5
zone 2 (us-east-2c)   store-3  services (Kafka, Postgres, Redis, workers, FeatureService, probe)
```

Losing any one zone leaves at least 3 of 5 Raft nodes, a majority, so writes
must continue. The drill checks that they do, measures how long they stop,
and checks the probe's history for linearizability.

## Cost

About $0.15 an hour with the defaults (5 × t4g.small + 1 × t4g.large, gp3
disks, us-east-2 on-demand prices; check the
[EC2 pricing page](https://aws.amazon.com/ec2/pricing/on-demand/) before you
rely on it). No NAT gateway, no load balancer, no EKS. A 3-hour session costs
under $1 of credits. **Always run `terraform destroy` when you finish.**

## Run it

Prerequisites: an AWS account with credits, `aws configure` done,
Terraform ≥ 1.6, an SSH key.

```bash
cd deploy/aws
cp terraform.tfvars.example terraform.tfvars    # fill in your IP, key, email
terraform init && terraform validate
terraform apply                                  # ~2 min to create, ~10 min for boot scripts

# Check the cluster formed (any store node; status shows role and term)
ssh ec2-user@$(terraform output -json store_nodes | jq -r '."1".public_ip') \
  'curl -s localhost:9100/readyz'

ZONE=0 OUTAGE=60 ./zone-outage.sh                # the drill
terraform destroy                                # always
```

Boot logs are in `/var/log/streamforge-boot.log` on each instance.

## What to measure, and what to write down

| Measurement | How | Compare with |
|---|---|---|
| Commit latency across zones | `bench` / `loadgen` from the services instance | the single-machine numbers in `bench/results/gate4` |
| Write unavailability during a zone outage | `zone-outage.sh` analysis (`analysis.txt`) | leader-crash on one machine (median 381 ms) |
| Is the history still linearizable? | Porcupine result in `analysis.txt` | must be yes |
| Leader handover on a planned restart | `sudo systemctl restart storenode` on the leader during a probe run | the crash case |

Only after you have run this and have the numbers: "Deployed the 5-node
Raft store across three AWS availability zones with Terraform; measured
X ms of write unavailability under a simulated zone outage."

## Why a network ACL for the outage

Removing security group rules does not cut connections AWS is already
tracking, so the gRPC streams between Raft nodes would keep working. A
network ACL is stateless: swapping the zone's subnet onto an ACL with no
allow rules drops every packet immediately, which is what a zone failure
looks like to the other nodes.
