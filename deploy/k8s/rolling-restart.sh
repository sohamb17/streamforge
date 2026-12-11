#!/usr/bin/env bash
# Rolling restart of the Raft StatefulSet under a linearizability probe.
#
# What it shows: Kubernetes restarts the 5 pods one at a time; each leader
# hands over on SIGTERM; readiness paces the rollout; the PDB keeps a
# majority up. The probe's history must stay linearizable, and the report
# gives the longest write gap (compare with leader-crash in faults/).
#
#   kind create cluster --name streamforge --config deploy/k8s/kind-cluster.yaml
#   docker build -t streamforge:dev . && kind load docker-image streamforge:dev --name streamforge
#   kubectl apply -k deploy/k8s && kubectl rollout status statefulset/storenode
#   deploy/k8s/rolling-restart.sh
set -euo pipefail
cd "$(dirname "$0")/../.."
OUT=bench/results/k8s/rolling-restart
rm -rf "$OUT" && mkdir -p "$OUT"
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

leader() {
  for i in 0 1 2 3 4; do
    if kubectl exec "storenode-$i" -- wget -qO- -T 2 localhost:9100/admin/status 2>/dev/null | grep -q '"role":"leader"'; then
      echo "storenode-$i"; return
    fi
  done
}

kubectl delete job probe --ignore-not-found >/dev/null
kubectl apply -f deploy/k8s/probe-job.yaml >/dev/null
kubectl wait --for=condition=Ready pod -l job-name=probe --timeout=60s >/dev/null
note "probe running; leader is $(leader)"
sleep 10

note "FAULT rollout restart of all 5 storenode pods"
kubectl rollout restart statefulset/storenode
kubectl rollout status statefulset/storenode --timeout=300s | tee -a "$OUT/events.txt"
note "rollout restart done; leader is $(leader)"

pod=$(kubectl get pod -l job-name=probe -o name | head -1)
kubectl wait --for=jsonpath='{.status.containerStatuses[?(@.name=="probe")].state.terminated.reason}'=Completed "$pod" --timeout=180s >/dev/null || true
kubectl cp "${pod#pod/}:/out" "$OUT/probe" -c holder >/dev/null
for i in 0 1 2 3 4; do kubectl logs "storenode-$i" --previous 2>/dev/null | grep -i "leadership transfer" >> "$OUT/events.txt" || true; done

# Analyze locally with the same Porcupine checker the Compose scenarios use.
go run ./cmd/probe -analyze "$OUT"
echo "Results in $OUT"
