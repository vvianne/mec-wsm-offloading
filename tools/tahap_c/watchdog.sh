#!/bin/bash
# Run on the laptop during the window. Every 20 s: guard.sh check on core-5g (read-only).
# On the first VIOLATION: stop only the load generator on gnb-2 (pkill pilot.py or the Tahap C runner) and exit 1.
# Also stops if the ssh check itself fails 3 times in a row (cannot observe -> do not keep loading).
# The run counts as finished only after 3 answered "not running" checks in a row: a failed ssh to gnb-2 is logged
# and watching continues (v4 calibration: one failed pgrep used to end the watchdog while the runner was alive).
# Usage: watchdog.sh <run_id> [process pattern]   (writes watchdog-<run_id>.log next to this script)
# WATCHDOG_SSH and WATCHDOG_SLEEP override the ssh binary and the interval, for offline tests only.
# ServerAlive: v6 SL a laptop WiFi drop left one ssh hanging after connect and the watchdog silent for 16 min.
# ServerAlive was not enough, ssh.exe hung after the remote command had ended; timeout bounds each call.
S="timeout 30 ${WATCHDOG_SSH:-/c/Windows/System32/OpenSSH/ssh.exe}"
O="-o BatchMode=yes -o ConnectTimeout=7 -o ServerAliveInterval=5 -o ServerAliveCountMax=3 -o StrictHostKeyChecking=yes"
PAT="${2:-[w]sm_prelim_gnb2_runner.py}"; LOG="$(dirname "$0")/watchdog-$1.log"; fails=0; started=0; gone=0
stop_load() { $S $O -T mec-gnb2 "pkill -f '[r]un_all.sh'; pkill -f '[l]oadgen/pilot.py'; pkill -f '[w]sm_prelim_gnb2_runner.py'; pkill -f '[w]sm_pod_traffic.py'; echo stopped" >> "$LOG" 2>&1; }
runner_state() { $S $O -T mec-gnb2 "pgrep -f '$PAT' >/dev/null && echo RUN || echo GONE" 2>/dev/null; }  # RUN, GONE, or empty
while :; do
  out=$($S $O -T mec-core '~/skripsi-wsm-mec/profile-svc-deploy/guard.sh check' 2>&1); rc=$?
  echo "$(date -u +%T) rc=$rc $out" >> "$LOG"
  echo "$(date -u +%T) UPF $($S $O -T mec-core '~/skripsi-wsm-mec/profile-svc-deploy/guard.sh upf' 2>&1)" >> "$LOG"
  if [ $rc -eq 0 ]; then fails=0; elif echo "$out" | grep -q '^VIOLATION'; then echo "ABORT: $out" | tee -a "$LOG"; stop_load; exit 1
  else fails=$((fails+1)); [ $fails -ge 3 ] && { echo "ABORT: guard unreachable" | tee -a "$LOG"; stop_load; exit 1; }; fi
  case "$(runner_state)" in
    RUN) started=1; gone=0;;
    GONE) [ $started = 1 ] && gone=$((gone+1));;
    *) echo "$(date -u +%T) runner state unknown: ssh to gnb-2 failed, still watching" >> "$LOG";;
  esac
  [ $gone -ge 3 ] && break
  sleep "${WATCHDOG_SLEEP:-20}"
done
echo "$(date -u +%T) run finished, watchdog exit" >> "$LOG"
