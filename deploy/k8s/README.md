# StreamForge on Kubernetes

The Raft store as a StatefulSet, tested with a rolling restart under a
linearizability probe. Runs locally on [kind](https://kind.sigs.k8s.io/) (free;
no managed Kubernetes bill).

```bash
kind create cluster --name streamforge --config deploy/k8s/kind-cluster.yaml
docker build -t streamforge:dev . && kind load docker-image streamforge:dev --name streamforge
kubectl apply -k deploy/k8s
kubectl rollout status statefulset/storenode
kubectl get pods -o wide -L topology.kubernetes.io/zone     # 2/2/1 across zones

deploy/k8s/rolling-restart.sh                               # restart all 5 pods under load
```

## Design decisions

| Question | Answer in `storenode.yaml` |
|---|---|
| How does a pod keep its Raft id? | StatefulSet ordinal: `storenode-N` is node N+1; peers are addressed by stable DNS names through the headless Service |
| Where does the WAL live? | A PersistentVolumeClaim per pod (`volumeClaimTemplates`), so a restarted pod recovers its log and vote instead of rejoining empty |
| How do peers find each other before anyone is "ready"? | `publishNotReadyAddresses: true` on the headless Service, and `podManagementPolicy: Parallel` |
| What does ready mean for a Raft node? | `/readyz`: it knows a leader and has applied what it knows is committed (within `-ready-lag`) |
| Can maintenance take out a majority? | No: the PodDisruptionBudget allows one voluntary disruption at a time, and readiness paces the rollout |
| What happens when the leader's pod is stopped? | SIGTERM triggers a leadership transfer to the most caught-up follower (`-transfer-on-stop`), so writes pause for one round trip instead of an election timeout |
| What if a zone goes down? | Topology spread puts the 5 pods 2/2/1 across 3 zones; any single zone loss leaves 3, a majority |

## Zone-outage drill on kind

```bash
kubectl cordon streamforge-worker && kubectl delete pod -l app=storenode \
  --field-selector spec.nodeName=streamforge-worker --wait=false
```

The pods on that "zone" stay Pending (DoNotSchedule keeps the spread), the
other three keep a majority, and writes continue. `kubectl uncordon` to heal.

## Not included

Kafka, Postgres, Redis and the stream worker still run in Docker Compose
(`deploy/compose`). The point of this directory is the stateful, consensus
part, which is where Kubernetes design decisions matter.
