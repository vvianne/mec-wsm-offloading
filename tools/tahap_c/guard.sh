#!/bin/bash
# READ-ONLY cluster guard, runs on core-5g (kubectl). Usage: guard.sh baseline | guard.sh check
# baseline: record restart counts / readiness of every pod.
# check:    print OK, or VIOLATION:<reason> (exit 1). bsf is a known CrashLoopBackOff pod and is ignored; keda-operator too (crash loop after the 17 Nov reboot, no ScaledObject in the cluster, user decision 17 Nov).
#           A pod gone from the baseline or a new pod in any namespace is a violation too: a rollout by another
#           user replaces pods under new names, which the restart check alone never saw (v4 repeat, 10 Nov 2026).
#           An empty pod list (kubectl failed) prints ERROR (exit 2), so the watchdog counts it as unreachable.
export LC_ALL=C  # byte order for sort and comm; the core-5g locale collates differently
B="$(dirname "$(readlink -f "$0")")/guard-baseline.txt"  # next to this script, wherever it lives
snap() { kubectl get pods -A --no-headers -o custom-columns='K:.metadata.namespace,N:.metadata.name,R:.status.containerStatuses[*].restartCount,READY:.status.containerStatuses[*].ready' \
  | awk 'NF >= 2 && $2 !~ /^(bsf-|keda-operator-)/ {print $1"/"$2, $3, $4}' | sort; }
case "$1" in
  baseline) snap > "$B"; wc -l < "$B";;
  check)
    cur=$(snap)
    [ -z "$cur" ] && { echo "ERROR:kubectl returned no pods"; exit 2; }
    gone=$(comm -23 <(awk '{print $1}' "$B" | sort) <(awk '{print $1}' <<< "$cur" | sort) | head -3 | tr '\n' ' ')
    new=$(comm -13 <(awk '{print $1}' "$B" | sort) <(awk '{print $1}' <<< "$cur" | sort) | head -3 | tr '\n' ' ')
    [ -n "$gone$new" ] && { echo "VIOLATION:pods changed gone=[${gone% }] new=[${new% }]"; exit 1; }
    # every pod, profile-svc included: restart count changed, or was Ready and is no longer
    while read -r k r rd; do
      b=$(awk -v k="$k" '$1==k {print $2" "$3}' "$B")
      [ -z "$b" ] && continue
      br=${b% *}; brd=${b#* }
      if [ "$r" != "$br" ] 2>/dev/null; then echo "VIOLATION:restart $k $br->$r"; exit 1; fi
      if [[ "$brd" != *false* && "$brd" != "<none>" && "$rd" == *false* ]]; then echo "VIOLATION:notready $k"; exit 1; fi
    done <<< "$cur"
    cpu=$(kubectl top node gnb-2 --no-headers | awk '{gsub("m","",$2); print $2}')
    [ "${cpu:-0}" -gt 3000 ] && { echo "VIOLATION:gnb-2 node cpu ${cpu}m"; exit 1; }
    echo "OK gnb-2=${cpu}m";;
  upf)
    ip=$(kubectl get pod upf-gnb-2-0 -n open5gs -o jsonpath='{.status.podIP}')
    echo "upf-gnb-2 ip=$ip $(curl -s -m4 http://$ip:9090/metrics | grep -E '^(fivegs_ep_n3_gtp_(in|out)datapktn3upf|fivegs_upffunction_upf_sessionnbr|process_cpu_seconds_total) ' | tr '
' ' ')";;
  *) echo "usage: $0 baseline|check"; exit 2;;
esac
