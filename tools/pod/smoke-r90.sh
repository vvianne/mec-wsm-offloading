#!/bin/bash
# Smoke run after the 24 Nov re-freeze: one short-schedule run through the per-run steps of main-session-r90.sh
# (guard 10/10, start, watchdog, stop, guard-after, run-notes, collect, merge, finalize with split, freeze_check).
# Not counted. Expected freeze_check differences: phase_schedule (short) and replication (smoke number, not in the frozen set).
#   tools/pod/smoke-r90.sh CASE METHOD [REP]     e.g. tools/pod/smoke-r90.sh mixed ED_DIAGNOSTIC 60
# REP must pass a seed screen for the short schedule (24 Nov: r50 fails V4 on 60/90 s phases, r60 passes).
set -u
CASE=${1:?CASE}; METHOD=${2:?METHOD}; REP=${3:-60}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 9
DESIGN=experiments/config/ratio90-design.json
OUTD="$ROOT/results/smoke-20261124"
export RUN=1 CORE_SSH=${CORE_SSH:-mec-core} GNB2_SSH=${GNB2_SSH:-mec-gnb2} RESULTS="$OUTD"
export SCHEDULE=WARMUP:60,NORMAL:90,HOTSPOT:150,RECOVERY:90  # HOTSPOT > detect time (~75 s) + margin; 22 Nov smoke used 90 s
S="timeout 60 /c/Windows/System32/OpenSSH/ssh.exe -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=5"
guard() { $S -n "$CORE_SSH" '~/skripsi-wsm-mec/profile-svc-deploy/guard.sh check' 2>&1; }
dz() { python -I -c "import json,sys; d=json.load(open('$DESIGN', encoding='utf-8')); print(eval(sys.argv[1]))" "$1" | tr -d '\r'; }
python -I tools/tahap_c/freeze_check.py || { echo "STOP: frozen files changed"; exit 2; }
PROFILE=$(dz "d['cases']['$CASE']['profile']"); FG=$(dz "d['cases']['$CASE']['fg']"); HOT=$(dz "d['cases']['$CASE']['hot_share']")
export BG_TOTAL_RPS=$(dz "d['cases']['$CASE']['bg_total_rps']") NORMAL_SHARE=$(dz "d['cases']['$CASE']['normal_share']")
mkdir -p "$OUTD"; LOG="$OUTD/session.log"
log() { echo "$(date -u +%T) $*" | tee -a "$LOG"; }
n=0; for i in $(seq 10); do guard | grep -q '^OK' && n=$((n+1)); sleep 3; done
log "smoke $CASE $METHOD guard OK $n/10, repo $(git rev-parse --short HEAD)"; [ "$n" = 10 ] || { log "STOP: guard not 10/10"; exit 2; }
RID=$(date -u +%Y%m%dT%H%M%SZ); D="$OUTD/_ops-$RID"; mkdir -p "$D"
guard > "$D/guard-before.txt"
log "RUN_ID=$RID profile=$PROFILE fg=$FG bg=$BG_TOTAL_RPS normal=$NORMAL_SHARE hot=$HOT schedule=$SCHEDULE"
bash tools/pod/pod-run.sh start "$RID" "$PROFILE" "$METHOD" "$REP" "$FG" "$HOT" > "$D/start.log" 2>&1 || { log "STOP: start failed"; exit 3; }
WN="smoke-$RID"; bash tools/tahap_c/watchdog.sh "$WN" '[w]sm_pod_traffic.py' > "$D/watchdog.out" 2>&1 & WD=$!
done_line=""
for i in $(seq 15); do
  sleep 60
  st=$($S -n "$GNB2_SSH" "tail -1 ~/mec-wsm/traffic/$RID.log; pgrep -f '[w]sm_pod_traffic.py.*$RID' >/dev/null && echo ALIVE || echo EXITED" 2>/dev/null | tr '\n' ' ')
  echo "$(date -u +%T) $i min: $st" >> "$D/progress.log"
  case "$st" in *EXITED*) done_line="$st"; break;; esac
done
bash tools/pod/pod-run.sh stop "$RID" > "$D/stop.log" 2>&1
sleep 25; kill $WD 2>/dev/null; wait $WD 2>/dev/null
mv "tools/tahap_c/watchdog-$WN.log" "$D/watchdog.log" 2>/dev/null
guard > "$D/guard-after.txt"
ev=""
grep -q ABORT "$D/watchdog.log" 2>/dev/null && ev="EVENT: watchdog $(grep ABORT "$D/watchdog.log" | head -1)"
grep -q '^OK' "$D/guard-after.txt" || ev="${ev:+$ev
}EVENT: guard-after $(cat "$D/guard-after.txt")"
case "$done_line" in *ARRIVALS*) ;; *) ev="${ev:+$ev
}EVENT: traffic did not finish normally: $done_line";; esac
{ echo "${ev:-NO_EVENTS}"; echo "SMOKE run after the 24 Nov re-freeze (WSM, ratio 90, S1 + S2), case $CASE, short schedule, not counted";
  echo "repo $(git rev-parse --short HEAD); UE via uesimtun0"; } > "$D/run-notes.txt"
bash tools/pod/pod-run.sh collect "$RID" > "$D/collect.log" 2>&1
bash tools/pod/pod-run.sh merge "$RID" "$D/guard-before.txt" > "$D/merge.log" 2>&1 || { log "STOP: merge failed"; exit 4; }
bash tools/pod/pod-run.sh finalize "$RID" "$D/guard-after.txt" "$D/run-notes.txt" > "$D/final.log" 2>&1
parts="$RESULTS/$RID/run"; [ "$PROFILE" = mixed ] && parts="$parts $(ls -d "$RESULTS/$RID"/split/run-*)"
python -I tools/tahap_c/freeze_check.py $parts > "$D/freeze-check.txt" 2>&1
for f in $parts; do [ -f "$f/tahap_c_verdict.json" ] && log "$(basename "$f") $(python -I -c "import json,sys; r=json.load(open(sys.argv[1])); print(r['verdict'], r.get('invalid') or '')" "$f/tahap_c_verdict.json" | tr -d '\r')"; done
log "freeze_check: $(grep -c '^FAIL' "$D/freeze-check.txt") FAIL of $(grep -cE '^(OK|FAIL)' "$D/freeze-check.txt"); $(head -1 "$D/run-notes.txt")"
log "SMOKE END $RID"
