#!/usr/bin/env bash
# Planned leader restart: `docker stop` sends SIGTERM, and storenode hands
# leadership to the most caught-up follower before exiting
# (-transfer-on-stop). Compare the unavailability window with leader-crash,
# where the cluster has to wait out an election timeout.
# Expect: leadership moves in one round trip; writes resume almost at once;
# the history stays linearizable; the restarted node converges.
source "$(dirname "$0")/lib.sh"
NAME=${NAME:-leader-transfer}
setup_scenario "$NAME"
start_probe 50
sleep 7
old=$(leader); snapshot_cluster before
note "FAULT graceful stop of leader node $old (SIGTERM, transfer on stop)"
docker stop -t 10 "$(ctr "$old")" >/dev/null
new=$(wait_leader "$old"); note "new leader is node $new"
docker logs --tail 20 "$(ctr "$old")" 2>&1 | grep -i "leadership transfer" | tee -a "$OUT/events.txt" || true
sleep 20
note "restart node $old"; docker start "$(ctr "$old")" >/dev/null
finish_probe
$COMPOSE run --rm -T tools probe -analyze "/results/faults/$NAME"
check_converged
