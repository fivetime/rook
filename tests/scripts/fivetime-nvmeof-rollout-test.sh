#!/usr/bin/env bash
# Fork-only integration test (fivetime/rook) for the NVMe-oF gateway rollout.
# Not meant for upstream: it exists to show, on a real Ceph cluster, what the
# rollout change fixes. Run after the CephCluster and toolbox are up.
#
#   A  hostNetwork, 1 instance: a pod template change must roll out. With the
#      default RollingUpdate the new pod stays Pending on the taken host ports.
#   B  pod network, 3 instances, upgrade checks on: a pod template change must
#      restart the gateways one at a time, never two unavailable together, and
#      end with every gateway AVAILABLE and ACTIVE on its own ANA group.
set -uo pipefail

NS=rook-ceph
OUT=${OUT:-/tmp/nvmeof-rollout}
mkdir -p "$OUT"
result=0

log() { echo "[$(date -u +%T)] $*"; }
tools() { kubectl -n "$NS" exec deploy/rook-ceph-tools -- "$@"; }
gwmap() { tools ceph nvme-gw show .nvmeof "$1" 2>/dev/null; }

apply_cr() { # name group instances hostNetwork rev
  kubectl apply -f - <<YAML
apiVersion: ceph.rook.io/v1
kind: CephNVMeOFGateway
metadata:
  name: $1
  namespace: $NS
spec:
  group: $2
  instances: $3
  hostNetwork: $4
  annotations:
    fivetime.test/rev: "$5"
YAML
}

# all gateways of group AVAILABLE and ACTIVE on their own ANA group
converged() { # group count
  gwmap "$1" | python3 -c '
import json,sys
d=json.load(sys.stdin); want=int(sys.argv[1]); gws=d.get("Created Gateways:",[])
def own(g):
    for e in g.get("ana states","").split(","):
        k,_,v=e.partition(":")
        if k.strip().isdigit() and int(k)==g.get("anagrp-id"): return v.strip()
    return ""
ok=len(gws)==want and all(g.get("Availability")=="AVAILABLE" and own(g)=="ACTIVE" for g in gws)
sys.exit(0 if ok else 1)' "$2"
}

wait_converged() { # group count timeout
  local end=$((SECONDS+$3))
  until converged "$1" "$2"; do
    [ $SECONDS -ge $end ] && { log "group $1 did not converge"; gwmap "$1"; return 1; }
    sleep 5
  done
}

# pods of the CR carrying the given rev, Running and Ready
ready_with_rev() { # cr rev
  kubectl -n "$NS" get pods -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$1" -o json | python3 -c '
import json,sys
rev=sys.argv[1]; n=0
for p in json.load(sys.stdin)["items"]:
    if p["metadata"].get("annotations",{}).get("fivetime.test/rev")!=rev: continue
    if p["status"].get("phase")!="Running": continue
    if all(c.get("ready") for c in p["status"].get("containerStatuses",[])): n+=1
print(n)' "$2"
}

dump() { # cr group
  kubectl -n "$NS" get pods -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$1" -o wide || true
  kubectl -n "$NS" get deploy -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$1" -o custom-columns=N:.metadata.name,STRATEGY:.spec.strategy.type,UPD:.status.updatedReplicas,READY:.status.readyReplicas || true
  kubectl -n "$NS" describe pods -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$1" | grep -A8 "^Events" || true
  gwmap "$2" || true
  kubectl -n "$NS" logs deploy/rook-ceph-operator --tail=80 | grep -i nvmeof || true
}

# ---------------------------------------------------------------- A
scenario_a() {
  local cr=hn group=group-hn
  log "A: hostNetwork, 1 instance"
  apply_cr $cr $group 1 true 1
  local end=$((SECONDS+600))
  until [ "$(ready_with_rev $cr 1)" = 1 ]; do
    [ $SECONDS -ge $end ] && { log "A: gateway never came up"; dump $cr $group; return 1; }
    sleep 5
  done
  wait_converged $group 1 600 || { dump $cr $group; return 1; }
  log "A: gateway up, changing the pod template"
  apply_cr $cr $group 1 true 2
  end=$((SECONDS+600))
  until [ "$(ready_with_rev $cr 2)" = 1 ] && [ "$(ready_with_rev $cr 1)" = 0 ]; do
    if [ $SECONDS -ge $end ]; then
      log "A: FAIL - the new gateway pod did not take over within 600s"
      dump $cr $group
      return 1
    fi
    sleep 5
  done
  wait_converged $group 1 600 || { log "A: FAIL - gateway not back in the map"; dump $cr $group; return 1; }
  log "A: PASS - new pod running, gateway AVAILABLE again"
  kubectl -n "$NS" delete cephnvmeofgateway $cr --wait=true --timeout=300s
  local end2=$((SECONDS+300))
  while kubectl -n "$NS" get pods -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$cr" --no-headers 2>/dev/null | grep -q .; do
    [ $SECONDS -ge $end2 ] && break; sleep 5
  done
}

# ---------------------------------------------------------------- B
scenario_b() {
  local cr=seq group=group-seq n=3
  log "B: pod network, $n instances, upgrade checks on"
  kubectl -n "$NS" patch cephcluster my-cluster --type merge -p '{"spec":{"skipUpgradeChecks":false}}'
  apply_cr $cr $group $n false 1
  local end=$((SECONDS+900))
  until [ "$(ready_with_rev $cr 1)" = $n ]; do
    [ $SECONDS -ge $end ] && { log "B: gateways never came up"; dump $cr $group; return 1; }
    sleep 5
  done
  wait_converged $group $n 900 || { dump $cr $group; return 1; }
  log "B: $n gateways converged, changing the pod template"

  # Sample pods and the gateway map every 2s while the rollout runs.
  local samples=$OUT/b-samples.jsonl
  : > "$samples"
  ( while true; do
      pods=$(kubectl -n "$NS" get pods -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$cr" -o json 2>/dev/null)
      map=$(gwmap $group)
      python3 - "$pods" "$map" >> "$samples" <<'PY'
import json,sys,time
try: pods=json.loads(sys.argv[1])["items"]
except Exception: pods=[]
try: gws=json.loads(sys.argv[2]).get("Created Gateways:",[])
except Exception: gws=None
ready={}
for p in pods:
    d=p["metadata"]["labels"].get("ceph_daemon_id","").rsplit("-",1)[-1]
    ok=p["status"].get("phase")=="Running" and all(c.get("ready") for c in p["status"].get("containerStatuses",[])) and not p["metadata"].get("deletionTimestamp")
    ready[d]=ready.get(d,False) or ok
avail=None if gws is None else {g["gw-id"].rsplit("-",1)[-1]:g.get("Availability") for g in gws}
print(json.dumps({"t":round(time.time(),1),"ready":ready,"avail":avail}))
PY
      sleep 2
    done ) &
  local sampler=$!

  apply_cr $cr $group $n false 2
  end=$((SECONDS+1800))
  until [ "$(ready_with_rev $cr 2)" = $n ] && converged $group $n; do
    if [ $SECONDS -ge $end ]; then
      kill $sampler; log "B: FAIL - rollout did not finish within 1800s"; dump $cr $group; return 1
    fi
    sleep 5
  done
  sleep 6; kill $sampler; wait $sampler 2>/dev/null

  python3 - "$samples" "$n" <<'PY'
import json,sys
n=int(sys.argv[2]); ids=[chr(ord("a")+i) for i in range(n)]
worst=0; bad=[]
for line in open(sys.argv[1]):
    s=json.loads(line)
    down=set(i for i in ids if not s["ready"].get(i))
    if s["avail"] is not None:
        down|=set(i for i in ids if s["avail"].get(i)!="AVAILABLE")
    worst=max(worst,len(down))
    if len(down)>1: bad.append((s["t"],sorted(down)))
print(f"B: {sum(1 for _ in open(sys.argv[1]))} samples, at most {worst} gateway(s) unavailable at once")
for t,d in bad[:20]: print(f"B:   t={t} unavailable={d}")
sys.exit(1 if bad else 0)
PY
  if [ $? -ne 0 ]; then log "B: FAIL - more than one gateway unavailable at the same time"; dump $cr $group; return 1; fi
  log "B: PASS - one gateway at a time, all $n converged"
}

scenario_a || result=1
scenario_b || result=1
[ $result = 0 ] && log "ALL PASS" || log "SOME SCENARIOS FAILED"
exit $result
