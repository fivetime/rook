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
  local last=0
  until converged "$1" "$2"; do
    [ $SECONDS -ge $end ] && { log "group $1 did not converge"; gwmap "$1"; return 1; }
    [ $((SECONDS-last)) -ge 60 ] && { last=$SECONDS; log "waiting for group $1:"; gwmap "$1" | grep -E '"gw-id"|Availability|ana states' || true; }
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
  local p
  for p in $(kubectl -n "$NS" get pods -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$1" -o name); do
    echo "--- $p (previous)"; kubectl -n "$NS" logs "$p" -c nvmeof-gateway --previous --tail=40 2>/dev/null || true
    echo "--- $p"; kubectl -n "$NS" logs "$p" -c nvmeof-gateway --tail=40 2>/dev/null || true
  done
  kubectl -n "$NS" logs deploy/rook-ceph-operator --tail=80 | grep -i nvmeof || true
}

# Scenarios share one node: a gateway left behind by a failed scenario keeps
# its host ports and the next scenario's pods stay Pending.
cleanup() {
  kubectl -n "$NS" delete cephnvmeofgateway --all --wait=true --timeout=300s || true
  local end=$((SECONDS+300))
  while kubectl -n "$NS" get pods -l app=rook-ceph-nvmeof -o name | grep -q .; do
    [ $SECONDS -ge $end ] && { kubectl -n "$NS" delete pods -l app=rook-ceph-nvmeof --force --grace-period=0 || true; break; }
    sleep 5
  done
}

# The mon keeps a gateway CREATED until it serves a subsystem with a listener
# (NVMeofGwMon "No-subsystems" / "No-listeners"), so give the group one with
# auto listeners: each gateway listens on its own pod or node address, which
# also survives the new pod IP after a restart. Gateways of a group share
# their state, one call is enough.
add_subsystem() { # cr group [extra cli args]
  local cr=$1 group=$2; shift 2
  local pod ip end=$((SECONDS+300))
  pod=$(kubectl -n "$NS" get pods -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$cr" -o name | head -1)
  ip=$(kubectl -n "$NS" get "$pod" -o jsonpath='{.status.podIP}')
  until kubectl -n "$NS" exec "$pod" -c nvmeof-gateway -- sh -c \
      "cd /src && python3 -m control.cli --server-address $ip --server-port 5500 $* subsystem add --subsystem nqn.2016-06.io.spdk:fivetime-$cr --no-group-append --network-mask 10.0.0.0/8 172.16.0.0/12" 2>&1 | tee /dev/stderr | grep -q "Successful\|already exists"; do
    [ $SECONDS -ge $end ] && { log "could not add a subsystem to $cr"; return 1; }
    sleep 5
  done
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
  add_subsystem $cr $group || { dump $cr $group; return 1; }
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
  add_subsystem $cr $group || { dump $cr $group; return 1; }
  wait_converged $group $n 900 || { dump $cr $group; return 1; }
  log "B: $n gateways converged, changing the pod template"

  # Sample pods and the gateway map every 2s while the rollout runs.
  local samples=$OUT/b-samples.jsonl
  : > "$samples"
  ( while true; do
      # pod JSON can exceed the argument size limit, pass it through files
      kubectl -n "$NS" get pods -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$cr" -o json > "$OUT/b-pods.json" 2>/dev/null
      gwmap $group > "$OUT/b-map.json"
      python3 - "$OUT/b-pods.json" "$OUT/b-map.json" >> "$samples" <<'PY'
import json,sys,time
try: pods=json.load(open(sys.argv[1]))["items"]
except Exception: pods=[]
try: gws=json.load(open(sys.argv[2])).get("Created Gateways:",[])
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

# ---------------------------------------------------------------- C
# hostNetwork so the gateway listens on the node IP, which goes in the
# server certificate.
scenario_c() {
  local cr=auth group=group-auth sub=nqn.2016-06.io.spdk:fivetime-auth
  local node_ip; node_ip=$(kubectl get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')
  log "C: DH-HMAC-CHAP host key and gRPC mutual TLS (node $node_ip)"
  local d; d=$(mktemp -d)  # throwaway test certificates, kept out of the uploaded artifact
  for n in server client; do
    local san=""; [ $n = server ] && san="-addext subjectAltName=IP:$node_ip"
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 \
      -subj "/CN=nvmeof-$n" -addext "basicConstraints=critical,CA:TRUE" $san \
      -keyout "$d/$n.key" -out "$d/$n.crt" 2>/dev/null
  done
  kubectl -n "$NS" create secret generic rook-ceph-nvmeof-$cr-mtls \
    --from-file="$d/server.key" --from-file="$d/server.crt" --from-file="$d/client.key" --from-file="$d/client.crt"
  kubectl apply -f - <<YAML
apiVersion: ceph.rook.io/v1
kind: CephNVMeOFGateway
metadata:
  name: $cr
  namespace: $NS
spec:
  group: $group
  instances: 1
  hostNetwork: true
  nvmeofConfig:
    gateway:
      enable_auth: "True"
YAML
  local end=$((SECONDS+600))
  until [ "$(kubectl -n "$NS" get pods -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$cr" -o jsonpath='{.items[*].status.containerStatuses[*].ready}')" = true ]; do
    [ $SECONDS -ge $end ] && { log "C: FAIL - gateway with enable_auth never became ready"; dump $cr $group; return 1; }
    sleep 5
  done
  local pod; pod=$(kubectl -n "$NS" get pods -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$cr" -o name | head -1)
  local tls="--server-cert /etc/ceph/mtls/server.crt --client-key /etc/ceph/mtls/client.key --client-cert /etc/ceph/mtls/client.crt"
  cli() { kubectl -n "$NS" exec "$pod" -c nvmeof-gateway -- sh -c "cd /src && python3 -m control.cli --server-address $node_ip --server-port 5500 $*"; }
  # the gateway may still be starting its gRPC server
  end=$((SECONDS+300))
  until cli "$tls" subsystem list >/dev/null 2>&1; do
    [ $SECONDS -ge $end ] && { log "C: FAIL - no gRPC answer with the client certificate"; cli "$tls" subsystem list; dump $cr $group; return 1; }
    sleep 5
  done
  local fail=0
  if cli subsystem list >/dev/null 2>&1; then log "C: FAIL - plaintext gRPC was accepted"; fail=1; else log "C: plaintext gRPC refused"; fi
  if kubectl -n "$NS" logs "$pod" -c nvmeof-gateway | grep -q "No valid encryption key file"; then
    log "C: FAIL - gateway has no encryption key"; fail=1
  fi
  local key; key=$(python3 -c 'import os,base64,zlib,struct;k=os.urandom(32);print("DHHC-1:00:"+base64.b64encode(k+struct.pack("<I",zlib.crc32(k))).decode()+":")')
  cli "$tls" subsystem add --subsystem $sub --no-group-append || { log "C: FAIL - subsystem add"; fail=1; }
  local out; out=$(cli "$tls" host add --subsystem $sub --host-nqn nqn.2014-08.org.nvmexpress:uuid:00000000-0000-4000-8000-000000000001 --dhchap-key "$key" 2>&1)
  echo "$out"
  if echo "$out" | grep -qi "fail\|error\|ENOKEY"; then log "C: FAIL - host add with a DH-HMAC-CHAP key"; fail=1; else log "C: host with DH-HMAC-CHAP key added"; fi
  # the CLI prints --format json output on stderr
  cli "$tls" --format json host list --subsystem $sub 2>&1 | grep -q '"use_dhchap": true' || { log "C: FAIL - host not listed with dhchap"; fail=1; }
  [ $fail = 0 ] || { dump $cr $group; return 1; }

  # The encryption key is per gateway group.
  local ek=rook-ceph-nvmeof-group-$group-encryption-key
  if [ "$(kubectl -n "$NS" get secret $ek -o jsonpath='{.metadata.annotations.ceph\.rook\.io/nvmeof-group}')" = $group ]; then
    log "C: encryption key secret $ek found"
  else
    log "C: FAIL - no encryption key secret $ek"; kubectl -n "$NS" get secrets; dump $cr $group; return 1
  fi

  # wait_new_pod <old pod> <why>: a different pod becomes ready and answers with the client certificate.
  wait_new_pod() {
    local old=$1 why=$2 end=$((SECONDS+600))
    while :; do
      pod=$(kubectl -n "$NS" get pods -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$cr" -o name | head -1)
      if [ -n "$pod" ] && [ "$pod" != "$old" ] && [ "$(kubectl -n "$NS" get pods -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$cr" -o name | wc -l)" = 1 ] \
        && cli "$tls" subsystem list >/dev/null 2>&1; then
        log "C: $why: $old replaced by $pod, which answers with the client certificate"; return 0
      fi
      [ $SECONDS -ge $end ] && { log "C: FAIL - $why: no new gateway answering"; dump $cr $group; return 1; }
      sleep 5
    done
  }
  dhchap_still_listed() {
    if cli "$tls" --format json host list --subsystem $sub 2>&1 | grep -q '"use_dhchap": true'; then
      log "C: $1: host still listed with its DH-HMAC-CHAP key"
    else
      log "C: FAIL - $1: host key lost"; cli "$tls" --format json host list --subsystem $sub; dump $cr $group; return 1
    fi
  }

  # Renewed certificates are rolled out without touching the CR.
  local old=$pod
  local hash0; hash0=$(kubectl -n "$NS" get deploy -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$cr" -o jsonpath='{.items[0].spec.template.metadata.annotations.mtls-hash}')
  for n in server client; do
    local san=""; [ $n = server ] && san="-addext subjectAltName=IP:$node_ip"
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 \
      -subj "/CN=nvmeof-$n-renewed" -addext "basicConstraints=critical,CA:TRUE" $san \
      -keyout "$d/$n.key" -out "$d/$n.crt" 2>/dev/null
  done
  kubectl -n "$NS" create secret generic rook-ceph-nvmeof-$cr-mtls --dry-run=client -o yaml \
    --from-file="$d/server.key" --from-file="$d/server.crt" --from-file="$d/client.key" --from-file="$d/client.crt" | kubectl apply -f -
  wait_new_pod "$old" "renewed certificates" || return 1
  local hash1; hash1=$(kubectl -n "$NS" get deploy -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$cr" -o jsonpath='{.items[0].spec.template.metadata.annotations.mtls-hash}')
  log "C: mtls-hash $hash0 -> $hash1"
  [ -n "$hash0" ] && [ "$hash0" != "$hash1" ] || { log "C: FAIL - mtls-hash did not change"; return 1; }
  kubectl -n "$NS" exec "$pod" -c nvmeof-gateway -- grep -q . /etc/ceph/mtls/server.crt
  [ "$(kubectl -n "$NS" exec "$pod" -c nvmeof-gateway -- cat /etc/ceph/mtls/server.crt)" = "$(cat "$d/server.crt")" ] \
    || { log "C: FAIL - the new pod does not have the renewed certificate"; return 1; }
  dhchap_still_listed "after the restart" || return 1

  # enable_auth from a configMapRef ConfigMap, with nvmeofConfig gone, still mounts the certificates.
  old=$pod
  kubectl -n "$NS" get configmap rook-ceph-nvmeof-$cr-a-config -o jsonpath='{.data.config}' > "$d/nvmeof.conf"
  grep -iq '^enable_auth *= *true' "$d/nvmeof.conf" || { log "C: FAIL - generated config has no enable_auth"; cat "$d/nvmeof.conf"; return 1; }
  kubectl -n "$NS" create configmap $cr-user-config --from-file=config="$d/nvmeof.conf"
  kubectl -n "$NS" patch cephnvmeofgateway $cr --type merge -p "{\"spec\":{\"nvmeofConfig\":null,\"configMapRef\":\"$cr-user-config\"}}"
  wait_new_pod "$old" "configMapRef with enable_auth" || return 1
  kubectl -n "$NS" get deploy -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$cr" -o jsonpath='{.items[0].spec.template.spec.volumes[*].configMap.name}' | grep -q "$cr-user-config" \
    || { log "C: FAIL - deployment does not use the configMapRef ConfigMap"; return 1; }
  dhchap_still_listed "with configMapRef" || return 1
  log "C: PASS"
}

# ---------------------------------------------------------------- D
# What limits the I/O of one exported volume, measured with fio through the
# kernel NVMe/TCP initiator on a 3-gateway group:
#   D1  rbd_qos_* on the RBD image (what Cinder's RBD driver sets for a
#       back-end QoS spec), changed while the namespace is exported
#   D2  the gateway's namespace QoS (SPDK bdev_set_qos_limit)
#   D3  D2 across a gateway failure and its return
scenario_d() {
  local cr=qos group=group-qos n=3 sub=nqn.2016-06.io.spdk:fivetime-qos pool=qospool img=qosimg
  local fail=0
  log "D: per-volume I/O limits"
  if ! sudo modprobe nvme_tcp; then
    # hosted runners ship the kernel without its extra modules
    log "D: installing linux-modules-extra-$(uname -r)"
    sudo apt-get update -qq >/dev/null
    sudo apt-get install -y -qq "linux-modules-extra-$(uname -r)" >/dev/null || true
    sudo modprobe nvme_tcp || { log "D: FAIL - no nvme_tcp module on this runner ($(uname -r))"; apt-cache search linux-modules-extra | grep "$(uname -r | cut -d- -f1,2)" | head -5; return 1; }
  fi
  log "D: nvme_core multipath=$(cat /sys/module/nvme_core/parameters/multipath)"
  kubectl apply -f - <<YAML
apiVersion: ceph.rook.io/v1
kind: CephBlockPool
metadata:
  name: $pool
  namespace: $NS
spec:
  failureDomain: osd
  replicated:
    size: 1
    requireSafeReplicaSize: false
---
apiVersion: ceph.rook.io/v1
kind: CephNVMeOFGateway
metadata:
  name: $cr
  namespace: $NS
spec:
  image: ${NVMEOF_IMAGE:-quay.io/ceph/nvmeof:1.7}
  group: $group
  instances: $n
  hostNetwork: false
YAML
  kubectl -n "$NS" wait cephblockpool/$pool --for=jsonpath='{.status.phase}'=Ready --timeout=600s || return 1
  local end=$((SECONDS+900))
  until [ "$(kubectl -n "$NS" get pods -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$cr" -o jsonpath='{.items[*].status.containerStatuses[*].ready}' | tr ' ' '\n' | grep -c true)" = $n ]; do
    [ $SECONDS -ge $end ] && { log "D: gateways never came up"; dump $cr $group; return 1; }
    sleep 5
  done
  add_subsystem $cr $group || { dump $cr $group; return 1; }
  wait_converged $group $n 900 || { dump $cr $group; return 1; }

  gwpod() { kubectl -n "$NS" get pods -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$cr" --field-selector=status.phase=Running -o name | head -1; }
  cli() { local p; p=$(gwpod); local ip; ip=$(kubectl -n "$NS" get "$p" -o jsonpath='{.status.podIP}')
          kubectl -n "$NS" exec "$p" -c nvmeof-gateway -- sh -c "cd /src && python3 -m control.cli --server-address $ip --server-port 5500 $*" 2>&1; }
  tools rbd create --size 4G $pool/$img || return 1
  cli namespace add --subsystem $sub --rbd-pool $pool --rbd-image $img
  cli host add --subsystem $sub --host-nqn "'*'"
  cli --format json namespace list --subsystem $sub | tee "$OUT/d-namespace.json"
  local nsid; nsid=$(python3 -c 'import json,sys; t=open(sys.argv[1]).read(); print(json.loads(t[t.find("{"):])["namespaces"][0]["nsid"])' "$OUT/d-namespace.json")
  [ -n "$nsid" ] || { log "D: FAIL - namespace not listed"; return 1; }
  cli gw version || true

  kubectl -n "$NS" apply -f - <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: nvme-client
  namespace: $NS
spec:
  hostNetwork: true
  hostPID: true
  restartPolicy: Never
  containers:
    - name: c
      image: alpine:3.21
      command: ["sh", "-c", "apk add --no-cache nvme-cli fio >/dev/null && touch /ready && sleep 86400"]
      securityContext: {privileged: true}
      volumeMounts:
        - {name: sys, mountPath: /sys}
  volumes:
    - {name: sys, hostPath: {path: /sys}}
YAML
  end=$((SECONDS+300))
  until kubectl -n "$NS" exec nvme-client -- test -f /ready 2>/dev/null; do
    [ $SECONDS -ge $end ] && { log "D: FAIL - client pod not ready"; kubectl -n "$NS" describe pod nvme-client | tail -20; return 1; }
    sleep 5
  done
  cl() { kubectl -n "$NS" exec nvme-client -- sh -c "$*"; }
  # The pod has its own /dev: make the nodes the kernel announced in /sys.
  cl "m=\$(cat /sys/class/misc/nvme-fabrics/dev); [ -e /dev/nvme-fabrics ] || mknod /dev/nvme-fabrics c \${m%:*} \${m#*:}" || { log "D: FAIL - no nvme-fabrics device"; return 1; }
  local hostid=00000000-0000-4000-8000-00000000d000
  local ip
  for ip in $(kubectl -n "$NS" get pods -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$cr" -o jsonpath='{.items[*].status.podIP}'); do
    cl "nvme connect -t tcp -a $ip -s 4420 -n $sub --hostnqn nqn.2014-08.org.nvmexpress:uuid:$hostid --hostid $hostid" || { log "D: FAIL - nvme connect $ip"; dump $cr $group; return 1; }
  done
  sleep 5
  local dev; dev=$(cl "for s in /sys/class/nvme-subsystem/*; do [ \"\$(cat \$s/subsysnqn)\" = $sub ] && ls \$s | grep -E '^nvme[0-9]+n[0-9]+\$' | head -1; done")
  [ -n "$dev" ] || { log "D: FAIL - no block device for $sub"; cl "nvme list; nvme list-subsys"; return 1; }
  cl "m=\$(cat /sys/block/$dev/dev); rm -f /dev/qosdev; mknod /dev/qosdev b \${m%:*} \${m#*:}" || { log "D: FAIL - mknod for $dev"; return 1; }
  log "D: device $dev"; dev=/dev/qosdev
  cl "nvme list-subsys" | tee "$OUT/d-subsys-before.txt"
  # allocate the image, so that reads do real I/O
  cl "fio --name=fill --filename=$dev --rw=write --bs=4M --direct=1 --ioengine=libaio --iodepth=8 --size=1G >/dev/null"

  # measure <tag> <fio rw> <bs> <seconds>: prints "<MiB/s read+write> <IOPS read+write>"
  measure() {
    local tag=$1 rw=$2 bs=$3 secs=$4
    cl "fio --name=$tag --filename=$dev --rw=$rw --rwmixread=50 --bs=$bs --size=1G --direct=1 --ioengine=libaio --iodepth=32 --time_based --runtime=$secs --output-format=json" > "$OUT/d-$tag.json" 2>"$OUT/d-$tag.err" || { log "D: fio $tag failed"; cat "$OUT/d-$tag.err"; echo "0 0"; return 1; }
    python3 - "$OUT/d-$tag.json" <<'PY'
import json,sys
t=open(sys.argv[1]).read(); j=json.loads(t[t.find("{"):])["jobs"][0]
print(round((j["read"]["bw_bytes"]+j["write"]["bw_bytes"])/1048576,2), round(j["read"]["iops"]+j["write"]["iops"]))
PY
  }
  # expect <what> <measured> <limit>: at most 10% over
  expect() { python3 -c 'import sys; m,l=float(sys.argv[2]),float(sys.argv[3]); ok=m<=l*1.1; print("D: %s: measured %s, limit %s -> %s"%(sys.argv[1],m,l,"within" if ok else "EXCEEDED")); sys.exit(0 if ok else 1)' "$@"; }

  local r
  r=($(measure base-bw randrw 1M 20));  local bw0=${r[0]}
  r=($(measure base-iops randrw 4k 20)); local iops0=${r[1]}
  log "D0: no limit: $bw0 MiB/s (1M randrw), $iops0 IOPS (4k randrw)"

  log "D1: rbd_qos_* on the image, set while exported"
  tools rbd config image set $pool/$img rbd_qos_bps_limit 10485760
  tools rbd config image set $pool/$img rbd_qos_iops_limit 500
  sleep 10
  r=($(measure rbd-bw randrw 1M 30));   expect "D1 rbd_qos_bps_limit read+write MiB/s" ${r[0]} 10 || log "D1: rbd_qos_bps_limit is NOT enforced"
  r=($(measure rbd-iops randrw 4k 30)); expect "D1 rbd_qos_iops_limit read+write IOPS" ${r[1]} 500 || log "D1: rbd_qos_iops_limit is NOT enforced"
  log "D1b: rbd_qos across a gateway failure and its return"
  local grp1; grp1=$(python3 -c 'import json,sys; t=open(sys.argv[1]).read(); print(json.loads(t[t.find("{"):])["namespaces"][0]["load_balancing_group"])' "$OUT/d-namespace.json")
  local gw1; gw1=$(gwmap $group | python3 -c 'import json,sys; print([g["gw-id"] for g in json.load(sys.stdin)["Created Gateways:"] if g.get("anagrp-id")==int(sys.argv[1])][0])' "$grp1")
  local victim1; victim1=$(kubectl -n "$NS" get pods -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$cr" -o name | grep -- "-${gw1##*-}-" | head -1)
  local dep1=${victim1#pod/}; dep1=${dep1%-*-*}
  log "D1b: namespace is in ANA group $grp1, served by $gw1 ($victim1)"
  kubectl -n "$NS" scale deploy/rook-ceph-operator --replicas=0
  kubectl -n "$NS" scale deploy/$dep1 --replicas=0
  kubectl -n "$NS" wait --for=delete "$victim1" --timeout=120s || true
  sleep 20
  gwmap $group | grep -E '"gw-id"|Availability|ana states' || true
  cl "nvme list-subsys" | tee "$OUT/d-subsys-rbd-failover.txt"
  r=($(measure rbd-fo-bw randrw 1M 30));   expect "D1b rbd_qos after failover read+write MiB/s" ${r[0]} 10 || fail=1
  python3 -c 'import sys; sys.exit(0 if float(sys.argv[1])>1 else 1)' ${r[0]} || { log "D1b: FAIL - no I/O after failover"; fail=1; }
  r=($(measure rbd-fo-iops randrw 4k 30)); expect "D1b rbd_qos after failover read+write IOPS" ${r[1]} 500 || fail=1
  kubectl -n "$NS" scale deploy/$dep1 --replicas=1
  kubectl -n "$NS" scale deploy/rook-ceph-operator --replicas=1
  wait_converged $group $n 900 || { dump $cr $group; return 1; }
  sleep 10
  cl "nvme list-subsys" | tee "$OUT/d-subsys-rbd-failback.txt"
  r=($(measure rbd-fb-bw randrw 1M 30));   expect "D1b rbd_qos after failback read+write MiB/s" ${r[0]} 10 || fail=1
  r=($(measure rbd-fb-iops randrw 4k 30)); expect "D1b rbd_qos after failback read+write IOPS" ${r[1]} 500 || fail=1
  log "D1: set_qos without --force while the image carries rbd_qos:"
  cli namespace set_qos --subsystem $sub --nsid $nsid --rw-megabytes-per-second 10 | tail -2
  tools rbd config image remove $pool/$img rbd_qos_bps_limit
  tools rbd config image remove $pool/$img rbd_qos_iops_limit
  sleep 10
  r=($(measure rbd-off-bw randrw 1M 20)); log "D1: after removing rbd_qos: ${r[0]} MiB/s"

  log "D2: namespace QoS on the gateway"
  cli namespace set_qos --subsystem $sub --nsid $nsid --rw-megabytes-per-second 10 --rw-ios-per-second 1000 | tail -2
  cli --format json namespace list --subsystem $sub > "$OUT/d-namespace-qos.json"
  r=($(measure ns-bw randrw 1M 30));    expect "D2 namespace read+write MiB/s" ${r[0]} 10 || fail=1
  r=($(measure ns-bw-read randread 1M 20));  expect "D2 namespace read-only MiB/s" ${r[0]} 10 || fail=1
  r=($(measure ns-bw-write randwrite 1M 20)); expect "D2 namespace write-only MiB/s" ${r[0]} 10 || fail=1
  r=($(measure ns-iops randrw 4k 30));  expect "D2 namespace read+write IOPS" ${r[1]} 1000 || fail=1
  python3 -c 'import sys; b,i=float(sys.argv[1]),float(sys.argv[2]); print("D: baseline is %.1fx the bandwidth limit and %.1fx the IOPS limit"%(b/10,i/1000)); sys.exit(0 if b>=15 and i>=1500 else 1)' "$bw0" "$iops0" \
    || log "D: WARNING - baseline too close to the limits, the result says little"

  log "D3: the gateway serving the namespace goes away"
  local grp; grp=$(python3 -c 'import json,sys; t=open(sys.argv[1]).read(); print(json.loads(t[t.find("{"):])["namespaces"][0]["load_balancing_group"])' "$OUT/d-namespace.json")
  local gw; gw=$(gwmap $group | python3 -c 'import json,sys; print([g["gw-id"] for g in json.load(sys.stdin)["Created Gateways:"] if g.get("anagrp-id")==int(sys.argv[1])][0])' "$grp")
  local victim; victim=$(kubectl -n "$NS" get pods -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$cr" -o name | grep -- "-${gw##*-}-" | head -1)
  log "D3: namespace is in ANA group $grp, served by $gw ($victim)"
  # keep it away long enough to measure on the gateway that takes over
  local dep=${victim#pod/}; dep=${dep%-*-*}
  kubectl -n "$NS" scale deploy/rook-ceph-operator --replicas=0
  kubectl -n "$NS" scale deploy/$dep --replicas=0
  kubectl -n "$NS" wait --for=delete "$victim" --timeout=120s || true
  sleep 20
  gwmap $group | grep -E '"gw-id"|Availability|ana states' || true
  cl "nvme list-subsys" | tee "$OUT/d-subsys-failover.txt"
  r=($(measure fo-bw randrw 1M 30));    expect "D3 after failover read+write MiB/s" ${r[0]} 10 || fail=1
  python3 -c 'import sys; sys.exit(0 if float(sys.argv[1])>1 else 1)' ${r[0]} || { log "D3: FAIL - no I/O after failover"; fail=1; }
  r=($(measure fo-iops randrw 4k 30));  expect "D3 after failover read+write IOPS" ${r[1]} 1000 || fail=1
  kubectl -n "$NS" scale deploy/$dep --replicas=1
  kubectl -n "$NS" scale deploy/rook-ceph-operator --replicas=1
  wait_converged $group $n 900 || { dump $cr $group; return 1; }
  sleep 10
  cl "nvme list-subsys" | tee "$OUT/d-subsys-failback.txt"
  r=($(measure fb-bw randrw 1M 30));    expect "D3 after failback read+write MiB/s" ${r[0]} 10 || fail=1
  r=($(measure fb-iops randrw 4k 30));  expect "D3 after failback read+write IOPS" ${r[1]} 1000 || fail=1

  cl "nvme disconnect -n $sub" || true
  kubectl -n "$NS" delete pod nvme-client --wait=false || true
  [ $fail = 0 ] && log "D: PASS" || { log "D: FAIL"; dump $cr $group; return 1; }
}

for s in ${SCENARIOS:-A B C}; do
  case $s in
    A) scenario_a || result=1 ;;
    B) scenario_b || result=1 ;;
    C) scenario_c || result=1 ;;
    D) scenario_d || result=1 ;;
  esac
  cleanup
done
[ $result = 0 ] && log "ALL PASS" || log "SOME SCENARIOS FAILED"
exit $result
