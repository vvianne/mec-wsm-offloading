#!/usr/bin/env bash
# Operator steps for the WSM controller in Pod form, run from the laptop (Git Bash).
#
# Dry run by default: every command is printed, none is executed. RUN=1 executes.
# Cluster writes happen only in: apply, up, start, stop, down (objects labelled app.kubernetes.io/part-of=mec-wsm).
# The three Pods stay up for a whole session (like the original controller Deployment), so the cluster guard,
# re-baselined after `up`, sees no new Pod per run. A run is armed and disarmed through run.json.
# preflight, collect, merge and finalize are read-only on the servers.
#
#   CORE_SSH=<ssh target of core-5g> GNB2_SSH=<ssh target of gnb-2> tools/pod/pod-run.sh <step> [args]
#   steps:
#     build                          code ConfigMap from git HEAD -> deployment/mec-wsm/generated/
#     preflight                      read-only checks before apply
#     apply                          RBAC, ConfigMaps, code ConfigMap, 3 Deployments (all replicas 0)
#     up                             scale DNS, probe and controller to 1 and wait until Ready (once per session)
#     start RUN_ID PROFILE METHOD REP FG_RPS [HOT]   arm one run, start its traffic; HOT = HOTSPOT %, default 65
#                                    PROFILE mixed: FG_RPS is the mix, e.g. urllc:5.67,embb:0.67,mmtc:9
#     stop RUN_ID                    disarm (controller: route back to LOCAL, manifest) and wait for the manifest
#     down                           scale the three Deployments to 0 (end of session)
#     collect RUN_ID                 copy both halves to results/pod-v7/<RUN_ID>/{controller,traffic}
#     merge RUN_ID [GUARD_BEFORE]    merge_run.py into results/pod-v7/<RUN_ID>/run
#     finalize RUN_ID GUARD_AFTER RUN_NOTES   copy guard-after and run-notes, then evaluate, profile_check, replay
set -euo pipefail

: "${CORE_SSH:?set CORE_SSH to the ssh target of core-5g}"
: "${GNB2_SSH:?set GNB2_SSH to the ssh target of gnb-2}"
GNB2_REPO=${GNB2_REPO:-'~/skripsi-wsm-mec/repos/mec-wsm'}  # clone of the same commit as the code ConfigMap
NS=mec-task-offloading
SCHEDULE=${SCHEDULE:-WARMUP:180,NORMAL:540,HOTSPOT:540,RECOVERY:540}  # main-run schedule; shorter only for smoke
BG_TOTAL_RPS=${BG_TOTAL_RPS:-16}  # ratio-90 option B sets ~23 (docs/draf/desain-rasio-90-20261123.md)
NORMAL_SHARE=${NORMAL_SHARE:-22}  # LOCAL background share in WARMUP, NORMAL and RECOVERY
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
MANIFESTS="$ROOT/deployment/mec-wsm"
RESULTS=${RESULTS:-"$ROOT/results/pod-v7"}  # main-session.sh sets results/main/runs

say() { printf '+'; printf ' %q' "$@"; printf '\n'; }
run() { say "$@"; if [ "${RUN:-0}" = 1 ]; then "$@"; fi; }
q() { printf '%q ' "$@"; }
core() { run ssh "$CORE_SSH" "$(q "$@")"; }  # ssh joins argv into one remote shell line, so quote each word
gnb2() { run ssh "$GNB2_SSH" "$(q "$@")"; }
gnb2_sh() { run ssh "$GNB2_SSH" "$1"; }     # one shell string: pipes, &&, $(...) and ~ run on gnb-2
core_apply() {  # file goes over stdin, so nothing is left on core
  say ssh "$CORE_SSH" kubectl apply -f - "<" "$1"
  if [ "${RUN:-0}" = 1 ]; then ssh "$CORE_SSH" kubectl apply -f - < "$1"; fi
}
need_run_id() { [[ "${1:-}" =~ ^[0-9]{8}T[0-9]{6}Z$ ]] || { echo "RUN_ID must look like 20261116T080000Z" >&2; exit 2; }; }

step=${1:-}; shift || true
case "$step" in
build)
  run python "$ROOT/tools/pod/build_code_configmap.py"
  ;;
preflight)
  core kubectl get nodes -L site -o wide
  core kubectl get ns "$NS" --show-labels                      # pod-security labels: hostNetwork, hostPath allowed?
  core kubectl -n "$NS" get deploy,cm,sa,role,rolebinding -o name
  core kubectl auth can-i create deployments -n "$NS"
  core timedatectl show -p NTPSynchronized
  gnb2 timedatectl show -p NTPSynchronized
  gnb2_sh 'ss -ltnup | grep -E ":(15353|18766|18082) " || echo "ports 15353 18766 18082 free"'
  gnb2_sh 'pgrep -af "[w]sm_prelim_gnb2_runner|[w]sm_pod_traffic" || echo "runner and traffic not running"'
  gnb2_sh "cd $GNB2_REPO && git rev-parse HEAD && git status --porcelain | head"
  ;;
apply)
  [ -f "$MANIFESTS/generated/05-code-configmap.json" ] || { echo "run build first" >&2; exit 2; }
  for f in 00-namespace.yaml 00-rbac.yaml 10-configmaps.yaml generated/05-code-configmap.json 30-controller.yaml 40-probe.yaml 50-dns.yaml; do
    core_apply "$MANIFESTS/$f"
  done
  ;;
up)
  core kubectl -n "$NS" scale deploy mec-wsm-dns mec-wsm-probe --replicas=1
  core kubectl -n "$NS" rollout status deploy/mec-wsm-dns deploy/mec-wsm-probe --timeout=300s
  core kubectl -n "$NS" scale deploy mec-wsm-controller --replicas=1
  core kubectl -n "$NS" rollout status deploy/mec-wsm-controller --timeout=300s
  core kubectl -n "$NS" get pods -l app.kubernetes.io/part-of=mec-wsm -o wide
  ;;
start)
  RUN_ID=${1:?RUN_ID}; PROFILE=${2:?PROFILE}; METHOD=${3:?METHOD}; REP=${4:?REP}; FG_RPS=${5:?FG_RPS}; HOT=${6:-65}
  need_run_id "$RUN_ID"
  FG_ARG="--fg-rps $FG_RPS"; [ "$PROFILE" = mixed ] && FG_ARG="--mix $FG_RPS"
  DEADLINE=$(date -u -d '+42 min' +%Y-%m-%dT%H:%M:%SZ)  # same margin as the pilots: 30 min schedule + slack
  RUN_JSON=$(printf '{"armed": true, "run_id": "%s", "profile": "%s", "method": "%s", "cycles": 200, "max_attempts": 250, "health_samples": 5, "deadline_utc": "%s"}'     "$RUN_ID" "$PROFILE" "$METHOD" "$DEADLINE")
  PATCH=$(python -c 'import json,sys; print(json.dumps({"data": {"run.json": sys.argv[1]}}))' "$RUN_JSON")
  core kubectl -n "$NS" patch configmap mec-wsm-run --type merge -p "$PATCH"
  # traffic waits for the first decision; setsid+nohup so a dropped laptop link does not end the run.
  # { ... & } backgrounds only the traffic: a trailing & on the && chain kept ssh open for the whole run.
  gnb2_sh "cd $GNB2_REPO && UE_IP=\$(ip -o -4 addr show dev uesimtun0 | awk '{print \$4}' | cut -d/ -f1) &&     mkdir -p ~/mec-wsm/traffic && { setsid nohup python3 -u tools/pod/wsm_pod_traffic.py --run-id $RUN_ID     --profile $PROFILE --method $METHOD --phase-schedule $SCHEDULE     --hot-share WARMUP:$NORMAL_SHARE,NORMAL:$NORMAL_SHARE,HOTSPOT:$HOT,RECOVERY:$NORMAL_SHARE $FG_ARG --bg-total-rps $BG_TOTAL_RPS     --replication $REP --deadline-utc $DEADLINE --fg-source-ip \$UE_IP     > ~/mec-wsm/traffic/$RUN_ID.log 2>&1 < /dev/null & }"
  echo "deadline $DEADLINE; follow: ssh $GNB2_SSH tail -f ~/mec-wsm/traffic/$RUN_ID.log"
  ;;
stop)
  RUN_ID=${1:?RUN_ID}; need_run_id "$RUN_ID"
  PATCH=$(python -c 'import json,sys; print(json.dumps({"data": {"run.json": json.dumps({"armed": False, "run_id": sys.argv[1], "profile": "mmtc", "method": "ED_DIAGNOSTIC", "cycles": 200, "max_attempts": 250, "health_samples": 5, "deadline_utc": "2026-01-01T00:00:00Z"})}}))' "$RUN_ID")
  core kubectl -n "$NS" patch configmap mec-wsm-run --type merge -p "$PATCH"
  core sh -c "for i in \$(seq 60); do test -f /var/lib/mec-wsm/runs/$RUN_ID/controller-manifest.json && echo manifest written && exit 0; sleep 2; done; echo 'STOP: no controller-manifest.json after 120 s'; exit 1"
  ;;
down)
  core kubectl -n "$NS" scale deploy mec-wsm-controller mec-wsm-probe mec-wsm-dns --replicas=0
  ;;
collect)
  RUN_ID=${1:?RUN_ID}; need_run_id "$RUN_ID"
  run mkdir -p "$RESULTS/$RUN_ID"
  say ssh "$CORE_SSH" tar -C /var/lib/mec-wsm/runs -cf - "$RUN_ID" "|" tar -C "$RESULTS/$RUN_ID" -xf -
  if [ "${RUN:-0}" = 1 ]; then
    ssh "$CORE_SSH" tar -C /var/lib/mec-wsm/runs -cf - "$RUN_ID" | tar -C "$RESULTS/$RUN_ID" -xf -
    mv "$RESULTS/$RUN_ID/$RUN_ID" "$RESULTS/$RUN_ID/controller"
  fi
  say ssh "$GNB2_SSH" tar -C '~/mec-wsm/traffic' -cf - "$RUN_ID" "$RUN_ID.log" "|" tar -C "$RESULTS/$RUN_ID" -xf -
  if [ "${RUN:-0}" = 1 ]; then
    ssh "$GNB2_SSH" tar -C '~/mec-wsm/traffic' -cf - "$RUN_ID" "$RUN_ID.log" | tar -C "$RESULTS/$RUN_ID" -xf -
    mv "$RESULTS/$RUN_ID/$RUN_ID" "$RESULTS/$RUN_ID/traffic"
  fi
  core kubectl -n "$NS" logs deploy/mec-wsm-controller --tail=-1 || true  # gone after stop; the Pod log is optional
  ;;
merge)
  RUN_ID=${1:?RUN_ID}; need_run_id "$RUN_ID"
  run python -I "$ROOT/tools/pod/merge_run.py" "$RESULTS/$RUN_ID/controller" "$RESULTS/$RUN_ID/traffic" \
    "$RESULTS/$RUN_ID/run" ${2:+--guard-file "$2"}
  ;;
finalize)
  RUN_ID=${1:?RUN_ID}; GUARD_AFTER=${2:?GUARD_AFTER}; NOTES=${3:?RUN_NOTES}; need_run_id "$RUN_ID"
  OUT="$RESULTS/$RUN_ID/run"
  run cp "$GUARD_AFTER" "$OUT/guard-after.txt"
  run cp "$NOTES" "$OUT/run-notes.txt"   # first line NO_EVENTS, or EVENT: lines; evaluate is BLOCKED otherwise
  if [ "${RUN:-0}" = 1 ] && grep -q '"profile": "mixed"' "$OUT/manifest.json"; then
    # mixed run: one single-profile run per profile, judged by the unchanged evaluator
    run python -I "$ROOT/tools/pod/split_mixed_run.py" "$OUT" "$RESULTS/$RUN_ID/split"
    for d in "$RESULTS/$RUN_ID"/split/*/; do run python -I "$ROOT/tools/tahap_c/evaluate.py" "${d%/}" || true; done
  else
    run python -I "$ROOT/tools/tahap_c/evaluate.py" "$OUT" || true
    run python -I "$ROOT/tools/tahap_c/profile_check.py" report "$OUT" || true
    run python -I "$ROOT/tools/tahap_c/raw_gate_replay.py" "$OUT/raw_gate_replay.json" "$OUT" || true
  fi
  ;;
*)
  sed -n '2,23p' "$0"; exit 2
  ;;
esac
