#!/bin/bash
# One main-experiment session of the ratio-90 design (experiments/config/ratio90-design.json): one replication,
# one pair per case in session_order (S1 mmtc, urllc, embb; S2 mixed), Static Local / WSM order by coin flip.
# The per-run steps are main-session.sh's (guard 10/10, guard-before, start, watchdog, wait, stop, guard-after,
# run-notes, collect, merge, finalize, freeze_check on the run). A mixed run is judged per profile on its split.
#
#   tools/pod/main-session-r90.sh REP        REP from the design's replications or reserve
#   DRY=1                                    checks and the order file only, no run (works before the re-freeze)
#   CUTOFF_UTC=2026-11-25T10:00:00Z          no new run starts at or after this time
#   RETRY="mixed-ed urllc-sl"                labels judged BLOCKED by operation; max 3 attempts per label
#   SESSION_NOTE="..."                       testbed context copied into every run-notes.txt
# Real runs need the design file in the freeze manifest (re-freeze), a passing freeze_check, both committed.
# Writes results/main/runs/<RUN_ID>/ (raw, gitignored) and results/main/sessions/r90-r<REP>/ (tracked).
set -u
REP=${1:?REP}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT" || exit 9
DESIGN=experiments/config/ratio90-design.json
FREEZE=experiments/config/main-experiment-freeze.json
export RUN=1 CORE_SSH=${CORE_SSH:-mec-core} GNB2_SSH=${GNB2_SSH:-mec-gnb2} RESULTS="$ROOT/results/main/runs"
SES="$ROOT/results/main/sessions/r90-r$REP"
S="timeout 60 /c/Windows/System32/OpenSSH/ssh.exe -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=5"
guard() { $S -n "$CORE_SSH" '~/skripsi-wsm-mec/profile-svc-deploy/guard.sh check' 2>&1; }
log() { echo "$(date -u +%T) $*" | tee -a "$SES/session.log"; }
dz() { python -I -c "import json,sys; d=json.load(open('$DESIGN', encoding='utf-8')); print(eval(sys.argv[1]))" "$1" | tr -d '\r'; }

dz "$REP in d['replications'] + d['reserve_replications']" | grep -q True || { echo "STOP: r$REP not in $DESIGN"; exit 2; }
if [ "${DRY:-0}" != 1 ]; then
  python -I -c "import json; f=json.load(open('$FREEZE', encoding='utf-8')); assert '$DESIGN' in f['files']" 2>/dev/null ||
    { echo "STOP: $DESIGN is not in the freeze manifest yet (re-freeze first)"; exit 2; }
  python -I tools/tahap_c/freeze_check.py || { echo "STOP: frozen files changed"; exit 2; }
  git diff --quiet HEAD -- "$FREEZE" "$DESIGN" docs/praregistrasi-eksperimen-utama.md ||
    { echo "STOP: commit the freeze manifest, the design and the preregistration first"; exit 2; }
fi
mkdir -p "$SES"
SCHEDULE=$(dz "d['schedule']"); export SCHEDULE

# Static Local / WSM order per pair by coin flip, written once before the first run of the session
if [ ! -f "$SES/order.txt" ]; then
  python -I -c "
import json, secrets, datetime
d = json.load(open('$DESIGN', encoding='utf-8'))
for c in d['session_order']:
    a = secrets.choice(('STATIC_LOCAL', 'ED_DIAGNOSTIC'))
    for m in (a, 'ED_DIAGNOSTIC' if a == 'STATIC_LOCAL' else 'STATIC_LOCAL'):
        print(c, m)
print('coin flips (secrets.choice) at', datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'))
" > "$SES/order.txt"
fi
log "session r90-r$REP design $(git log -1 --format=%h -- "$DESIGN") freeze $(git log -1 --format=%h -- "$FREEZE"); $(tail -1 "$SES/order.txt")"
[ "${DRY:-0}" = 1 ] && { cat "$SES/order.txt"; exit 0; }

# fd 3: ssh inside the loop reads stdin and once swallowed the rest of the order file (17 Nov)
while read -r CASE METHOD <&3; do
  case "$CASE" in ''|coin*) continue;; esac
  PROFILE=$(dz "d['cases']['$CASE']['profile']"); FG=$(dz "d['cases']['$CASE']['fg']"); HOT=$(dz "d['cases']['$CASE']['hot_share']")
  export BG_TOTAL_RPS=$(dz "d['cases']['$CASE']['bg_total_rps']") NORMAL_SHARE=$(dz "d['cases']['$CASE']['normal_share']")
  m=$([ "$METHOD" = STATIC_LOCAL ] && echo sl || echo ed); LABEL="$CASE-$m"
  if grep -Eq "^$LABEL [0-9TZ]+ DONE " "$SES/summary.txt" 2>/dev/null && ! [[ " ${RETRY:-} " == *" $LABEL "* ]]; then
    log "$LABEL already DONE, skip"; continue
  fi
  tries=$(grep -c "^$LABEL " "$SES/summary.txt" 2>/dev/null); [ "${tries:-0}" -ge 3 ] && { log "$LABEL 3 attempts used, skip"; continue; }
  if [ -n "${CUTOFF_UTC:-}" ] && [ "$(date -u +%s)" -ge "$(date -u -d "$CUTOFF_UTC" +%s)" ]; then log "STOP: past $CUTOFF_UTC, no new run"; exit 5; fi
  n=0; for i in $(seq 10); do guard | grep -q '^OK' && n=$((n+1)); sleep 3; done
  log "$LABEL guard OK $n/10"; [ "$n" = 10 ] || { log "STOP: guard not 10/10: $(guard)"; exit 2; }
  RID=$(date -u +%Y%m%dT%H%M%SZ); D="$SES/$LABEL-$RID"; mkdir -p "$D"
  guard > "$D/guard-before.txt"; grep -q '^OK' "$D/guard-before.txt" || { log "STOP: guard-before $(cat "$D/guard-before.txt")"; exit 2; }
  UE=$($S -n "$GNB2_SSH" "ip -o -4 addr show dev uesimtun0 | awk '{print \$4}'")
  log "$LABEL RUN_ID=$RID profile=$PROFILE fg=$FG bg=$BG_TOTAL_RPS normal=$NORMAL_SHARE hot=$HOT ue=$UE"
  bash tools/pod/pod-run.sh start "$RID" "$PROFILE" "$METHOD" "$REP" "$FG" "$HOT" > "$D/start.log" 2>&1 || { log "STOP: start failed"; cat "$D/start.log"; exit 3; }
  WN="r90-r$REP-$LABEL-$RID"
  bash tools/tahap_c/watchdog.sh "$WN" '[w]sm_pod_traffic.py' > "$D/watchdog.out" 2>&1 &
  WD=$!
  done_line=""
  for i in $(seq 50); do
    sleep 60
    st=$($S -n "$GNB2_SSH" "tail -1 ~/mec-wsm/traffic/$RID.log; pgrep -f '[w]sm_pod_traffic.py.*$RID' >/dev/null && echo ALIVE || echo EXITED" 2>/dev/null | tr '\n' ' ')
    echo "$(date -u +%T) $i min: $st" >> "$D/progress.log"
    case "$st" in *EXITED*) done_line="$st"; break;; esac
  done
  [ -n "$done_line" ] || log "WARN: traffic still alive after 50 min"
  bash tools/pod/pod-run.sh stop "$RID" > "$D/stop.log" 2>&1 || log "WARN: stop did not see the manifest"
  sleep 25; kill $WD 2>/dev/null; wait $WD 2>/dev/null
  mv "tools/tahap_c/watchdog-$WN.log" "$D/watchdog.log" 2>/dev/null
  guard > "$D/guard-after.txt"
  ev=""
  grep -q ABORT "$D/watchdog.log" 2>/dev/null && ev="EVENT: watchdog $(grep ABORT "$D/watchdog.log" | head -1)"
  grep -q '^OK' "$D/guard-after.txt" || ev="${ev:+$ev
}EVENT: guard-after $(cat "$D/guard-after.txt")"
  case "$done_line" in *ARRIVALS*) ;; *) ev="${ev:+$ev
}EVENT: traffic did not finish normally: $done_line";; esac
  {
    echo "${ev:-NO_EVENTS}"
    echo "main experiment ratio-90, case $CASE ($(dz "d['cases']['$CASE']['scenario']")), r$REP, $LABEL, attempt $((${tries:-0}+1))"
    echo "design $(git log -1 --format=%h -- "$DESIGN"); freeze $(git log -1 --format=%h -- "$FREEZE"); order: $(tail -1 "$SES/order.txt")"
    echo "UE uesimtun0 $UE. ${SESSION_NOTE:-}"
  } > "$D/run-notes.txt"
  bash tools/pod/pod-run.sh collect "$RID" > "$D/collect.log" 2>&1
  bash tools/pod/pod-run.sh merge "$RID" "$D/guard-before.txt" > "$D/merge.log" 2>&1 || { log "STOP: merge failed"; tail -5 "$D/merge.log"; echo "$LABEL $RID EVENT merge failed" >> "$SES/summary.txt"; exit 4; }
  bash tools/pod/pod-run.sh finalize "$RID" "$D/guard-after.txt" "$D/run-notes.txt" > "$D/final.log" 2>&1
  OUT="$RESULTS/$RID/run"
  cp "$OUT/manifest.json" "$D/" 2>/dev/null
  python -I tools/tahap_c/freeze_check.py "$OUT" > "$D/freeze-check.txt" 2>&1 || { log "STOP: run does not match the freeze"; cat "$D/freeze-check.txt"; echo "$LABEL $RID EVENT freeze mismatch" >> "$SES/summary.txt"; exit 4; }
  verdicts="$OUT/tahap_c_verdict.json"; [ "$PROFILE" = mixed ] && verdicts=$(ls "$RESULTS/$RID"/split/*/tahap_c_verdict.json)
  v=$(for f in $verdicts; do python -I -c "import json,sys; r=json.load(open(sys.argv[1])); print(sys.argv[1].split('/')[-2], r['verdict'], r.get('invalid') or '')" "$f"; done 2>&1 | tr -d '\r' | tr '\n' ';')
  status=$([ -z "$ev" ] && echo DONE || echo EVENT)
  log "$LABEL $status evaluate.py $v"
  echo "$LABEL $RID $status $v" >> "$SES/summary.txt"
  sleep 60
done 3< <(tr -d '\r' < "$SES/order.txt")

# S1 verdict of each WSM run against its Static Local pair (the main rule); a mixed pair per profile on its split
for c in $(dz "' '.join(d['session_order'])"); do
  sl=$(grep -E "^$c-sl [0-9TZ]+ DONE " "$SES/summary.txt" | tail -1 | cut -d' ' -f2)
  ed=$(grep -E "^$c-ed [0-9TZ]+ DONE " "$SES/summary.txt" | tail -1 | cut -d' ' -f2)
  [ -n "$sl" ] && [ -n "$ed" ] || continue
  if [ "$c" = mixed ]; then parts=$(cd "$RESULTS/$ed/split" && ls -d run-*); else parts=run; fi
  for part in $parts; do
    eddir="$RESULTS/$ed/run"; sldir="$RESULTS/$sl/run"
    [ "$part" = run ] || { eddir="$RESULTS/$ed/split/$part"; sldir="$RESULTS/$sl/split/$part"; }
    python -I tools/tahap_c/evaluate_s1.py "$eddir" "$sldir" > "$SES/$c-$part-ed-$ed.s1.json" 2>&1
    log "$c $part S1 WSM $ed vs SL $sl: $(python -I -c "import json,sys; r=json.load(open(sys.argv[1])); print(r['verdict'], r.get('invalid') or '')" "$SES/$c-$part-ed-$ed.s1.json" | tr -d '\r')"
  done
done
log "SESSION END r90-r$REP"
