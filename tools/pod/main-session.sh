#!/bin/bash
# One main-experiment session (docs/praregistrasi-eksperimen-utama.md sections 3-4): one HOTSPOT level, one
# replication, 3 pairs in the order mmtc, urllc, embb.
#
#   tools/pod/main-session.sh HOT REP        HOT 65|90; REP from the frozen scenario or the reserve
#   CUTOFF_UTC=2026-11-21T10:00:00Z          no new run starts at or after this time (default: none)
#   RETRY="mmtc-ed urllc-sl"                 labels the operator judged BLOCKED by operation (prereg 4); max 3 attempts
#   SESSION_NOTE="..."                       testbed context copied into every run-notes.txt (idle pods, reboots)
#   DRY=1                                    only checks and the order file, no run
#
# Before: pod-run.sh up once, guard re-baselined with consent, laptop on LAN and charger (prereg 4).
# Per run: guard 10/10, guard-before, start (arm + traffic), watchdog, wait for traffic exit, stop (disarm),
# guard-after, run-notes, collect, merge, finalize (evaluate.py), freeze_check on the run manifest.
# Stops the session on any failed precondition. Rerunning the same HOT REP skips labels already DONE.
# Writes results/main/runs/<RUN_ID>/ (raw, gitignored) and results/main/sessions/h<HOT>-r<REP>/ (tracked).
set -u
HOT=${1:?HOT 65|90}; REP=${2:?REP}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT" || exit 9
export RUN=1 CORE_SSH=${CORE_SSH:-mec-core} GNB2_SSH=${GNB2_SSH:-mec-gnb2} RESULTS="$ROOT/results/main/runs"
SES="$ROOT/results/main/sessions/h$HOT-r$REP"
S="timeout 60 /c/Windows/System32/OpenSSH/ssh.exe -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=5"
guard() { $S -n "$CORE_SSH" '~/skripsi-wsm-mec/profile-svc-deploy/guard.sh check' 2>&1; }
log() { echo "$(date -u +%T) $*" | tee -a "$SES/session.log"; }
fz() { python -I -c "import json,sys; f=json.load(open('experiments/config/main-experiment-freeze.json', encoding='utf-8')); print(eval(sys.argv[1]))" "$1" | tr -d '\r'; }

# frozen scenario and replication; 65 % sessions all done before any 90 % session (prereg 3, rule 2)
SCEN=$(fz "next((k for k, s in f['scenarios'].items() if s['hotspot_pct'] == $HOT), '')")
[ -n "$SCEN" ] || { echo "STOP: HOT=$HOT is no frozen scenario"; exit 2; }
fz "$REP in f['scenarios']['$SCEN']['replications'] + f['reserve_replications']" | grep -q True || { echo "STOP: r$REP not frozen for $SCEN"; exit 2; }
if [ "$HOT" != 65 ]; then
  for r in $(fz "' '.join(map(str, f['scenarios']['h65']['replications']))"); do
    n=$(grep -oE "^[a-z]+-(sl|ed) [0-9TZ]+ DONE " "results/main/sessions/h65-r$r/summary.txt" 2>/dev/null | cut -d' ' -f1 | sort -u | wc -l)
    [ "${n:-0}" -ge 6 ] || { echo "STOP: 65 % session r$r not complete ($n/6 DONE); 65 % comes first"; exit 2; }
  done
fi
python -I tools/tahap_c/freeze_check.py || { echo "STOP: frozen files changed"; exit 2; }
mkdir -p "$SES"
PREREG=$(git log -1 --format=%H -- docs/praregistrasi-eksperimen-utama.md)
FREEZE_COMMIT=$(git log -1 --format=%H -- experiments/config/main-experiment-freeze.json)
# prereg 0: committed before the first run; the hashes alone would accept an uncommitted copy
[ -n "$FREEZE_COMMIT" ] && git diff --quiet HEAD -- experiments/config/main-experiment-freeze.json docs/praregistrasi-eksperimen-utama.md ||
  { echo "STOP: commit the freeze manifest and the preregistration first"; exit 2; }

# SL/WSM order per pair by coin flip, written once before the first run of the session (prereg 3, rule 3)
if [ ! -f "$SES/order.txt" ]; then
  python -I -c "
import secrets, datetime
fg = {'mmtc': 27, 'urllc': 17, 'embb': 2}
for p in ('mmtc', 'urllc', 'embb'):
    a = secrets.choice(('STATIC_LOCAL', 'ED_DIAGNOSTIC'))
    for m in (a, 'ED_DIAGNOSTIC' if a == 'STATIC_LOCAL' else 'STATIC_LOCAL'):
        print(p, fg[p], m)
print('coin flips (secrets.choice) at', datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'))
" > "$SES/order.txt"
fi
log "session h$HOT-r$REP prereg $PREREG freeze $FREEZE_COMMIT; $(tail -1 "$SES/order.txt")"
[ "${DRY:-0}" = 1 ] && { cat "$SES/order.txt"; exit 0; }

# fd 3: ssh inside the loop reads stdin and once swallowed the rest of the order file (17 Nov)
while read -r PROFILE FG METHOD <&3; do
  case "$PROFILE" in ''|coin*) continue;; esac
  m=$([ "$METHOD" = STATIC_LOCAL ] && echo sl || echo ed)
  LABEL="$PROFILE-$m"
  if grep -Eq "^$LABEL [0-9TZ]+ DONE " "$SES/summary.txt" 2>/dev/null && ! [[ " ${RETRY:-} " == *" $LABEL "* ]]; then
    log "$LABEL already DONE, skip"; continue
  fi
  tries=$(grep -c "^$LABEL " "$SES/summary.txt" 2>/dev/null); [ "${tries:-0}" -ge 3 ] && { log "$LABEL 3 attempts used, skip"; continue; }
  if [ -n "${CUTOFF_UTC:-}" ] && [ "$(date -u +%s)" -ge "$(date -u -d "$CUTOFF_UTC" +%s)" ]; then log "STOP: past $CUTOFF_UTC, no new run"; exit 5; fi
  n=0; for i in $(seq 10); do guard | grep -q '^OK' && n=$((n+1)); sleep 3; done
  log "$LABEL guard OK $n/10"; [ "$n" = 10 ] || { log "STOP: guard not 10/10: $(guard)"; exit 2; }
  RID=$(date -u +%Y%m%dT%H%M%SZ)
  D="$SES/$LABEL-$RID"; mkdir -p "$D"
  guard > "$D/guard-before.txt"; grep -q '^OK' "$D/guard-before.txt" || { log "STOP: guard-before $(cat "$D/guard-before.txt")"; exit 2; }
  UE=$($S -n "$GNB2_SSH" "ip -o -4 addr show dev uesimtun0 | awk '{print \$4}'")
  log "$LABEL RUN_ID=$RID method=$METHOD fg=$FG ue=$UE"
  bash tools/pod/pod-run.sh start "$RID" "$PROFILE" "$METHOD" "$REP" "$FG" "$HOT" > "$D/start.log" 2>&1 || { log "STOP: start failed"; cat "$D/start.log"; exit 3; }
  WN="main-h$HOT-r$REP-$LABEL-$RID"  # one watchdog log per attempt: a shared log flagged later attempts (17 Nov)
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
    echo "main experiment, scenario $SCEN (HOTSPOT $HOT %), r$REP, $LABEL, attempt $((${tries:-0}+1)); Pod form, code $(fz "f['identity']['pod_code_commit']")"
    echo "prereg commit $PREREG; freeze commit $FREEZE_COMMIT; order: $(tail -1 "$SES/order.txt")"
    echo "UE uesimtun0 $UE. ${SESSION_NOTE:-}"
  } > "$D/run-notes.txt"
  bash tools/pod/pod-run.sh collect "$RID" > "$D/collect.log" 2>&1
  bash tools/pod/pod-run.sh merge "$RID" "$D/guard-before.txt" > "$D/merge.log" 2>&1 || { log "STOP: merge failed"; tail -5 "$D/merge.log"; echo "$LABEL $RID EVENT merge failed" >> "$SES/summary.txt"; exit 4; }
  bash tools/pod/pod-run.sh finalize "$RID" "$D/guard-after.txt" "$D/run-notes.txt" > "$D/final.log" 2>&1
  OUT="$RESULTS/$RID/run"
  cp "$OUT/tahap_c_verdict.json" "$OUT/manifest.json" "$D/" 2>/dev/null
  python -I tools/tahap_c/freeze_check.py "$OUT" > "$D/freeze-check.txt" 2>&1 || { log "STOP: run does not match the freeze"; cat "$D/freeze-check.txt"; echo "$LABEL $RID EVENT freeze mismatch" >> "$SES/summary.txt"; exit 4; }
  v=$(python -I -c "import json,sys; r=json.load(open(sys.argv[1])); print(r['verdict'], r.get('invalid') or '', {k: c['verdict'] for k, c in r.get('criteria', {}).items()})" "$OUT/tahap_c_verdict.json" 2>&1 | tr -d '\r')
  status=$([ -z "$ev" ] && echo DONE || echo EVENT)
  log "$LABEL $status evaluate.py $v"
  echo "$LABEL $RID $status $v" >> "$SES/summary.txt"
  sleep 60
done 3< <(tr -d '\r' < "$SES/order.txt")

# S1 verdict of each WSM run against its SL (the main rule): tells the operator which BLOCKED is operational
for p in mmtc urllc embb; do
  sl=$(grep -E "^$p-sl [0-9TZ]+ DONE " "$SES/summary.txt" | tail -1 | cut -d' ' -f2)
  ed=$(grep -E "^$p-ed [0-9TZ]+ DONE " "$SES/summary.txt" | tail -1 | cut -d' ' -f2)
  [ -n "$sl" ] && [ -n "$ed" ] || continue
  python -I tools/tahap_c/evaluate_s1.py "$RESULTS/$ed/run" "$RESULTS/$sl/run" > "$SES/$p-ed-$ed.s1.json" 2>&1
  log "$p S1 WSM $ed vs SL $sl: $(python -I -c "import json,sys; r=json.load(open(sys.argv[1])); print(r['verdict'], r.get('invalid') or '')" "$SES/$p-ed-$ed.s1.json" | tr -d '\r')"
done
log "SESSION END h$HOT-r$REP"
