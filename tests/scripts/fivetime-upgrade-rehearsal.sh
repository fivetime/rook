#!/usr/bin/env bash
# Fork-only rehearsal (fivetime/rook) of the production upgrade:
#   Rook v1.20.6-fivetime + Ceph v20.2.4-fivetime  ->  Ceph v20.2.5-fivetime  ->  Rook v1.21.4-fivetime
# The NVMe-oF gateway is set up the way production runs it: state in a pool the
# CR names, hostNetwork, enable_auth with gRPC mutual TLS, a listener under the
# node's host name, a host with a DH-HMAC-CHAP key, and a kernel initiator with
# data on a namespace. Every step must leave all of that in place.
#
# Expects the old CRDs/common/operator to be installed from $OLD (a directory
# with the v1.20.6-fivetime example manifests) and the cluster to be up.
set -uo pipefail

NS=rook-ceph
OUT=${OUT:-/tmp/upgrade-rehearsal}
NEW_CEPH_IMAGE=${NEW_CEPH_IMAGE:?}
NEW_ROOK_IMAGE=${NEW_ROOK_IMAGE:?}
NEW_ROOK_VERSION=${NEW_ROOK_VERSION:-v1.21.4}
NVMEOF_IMAGE=${NVMEOF_IMAGE:-quay.io/ceph/nvmeof:1.7}
# the separately built NFS server image the cluster runs (nfs-ganesha V15)
GANESHA_IMAGE=${GANESHA_IMAGE:-ghcr.io/fivetime/ceph-nfs-ganesha@sha256:81014800c636fb51ad395ed3618643cc725af354b272ab54a1209f128de9439c}
NFS15_OK=no
mkdir -p "$OUT"

CR=nvmeof GROUP=group-a STATE_POOL=nvmeof-rbd-pool OTHER_POOL=.nvmeof DATA_POOL=datapool IMG=vol1
# operator without the fork-only spec.pool patch, for the last phase
NOPOOL_ROOK_IMAGE=${NOPOOL_ROOK_IMAGE:-}
NOPOOL_REF=${NOPOOL_REF:-v1.21.4-fivetime}
SUB=nqn.2016-06.io.spdk:cinder
HOST_KEYED=nqn.2014-08.org.nvmexpress:uuid:00000000-0000-4000-8000-00000000a001
HOST_PLAIN=nqn.2014-08.org.nvmexpress:uuid:00000000-0000-4000-8000-00000000b002
HOSTID_PLAIN=00000000-0000-4000-8000-00000000b002

log() { echo "[$(date -u +%T)] $*"; }
die() { log "FAIL - $*"; dump; exit 1; }
tools() { kubectl -n "$NS" exec deploy/rook-ceph-tools -- "$@"; }
gwpod() { kubectl -n "$NS" get pods -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$CR" -o name | head -1; }
TLS="--server-cert /etc/ceph/mtls/server.crt --client-key /etc/ceph/mtls/client.key --client-cert /etc/ceph/mtls/client.crt"
# the CLI prints --format json output on stderr
cli() { kubectl -n "$NS" exec "$(gwpod)" -c nvmeof-gateway -- sh -c "cd /src && python3 -m control.cli --server-address $NODE_IP --server-port 5500 $TLS $*" 2>&1; }
cl() { kubectl -n "$NS" exec nvme-client -- sh -c "$*"; }

dump() {
  kubectl -n "$NS" get pods -o wide || true
  kubectl -n "$NS" get cephcluster,cephnvmeofgateway,cephnfs,cephfilesystem,cephblockpool || true
  tools ceph status || true
  tools ceph nvme-gw show $STATE_POOL $GROUP || true
  tools ceph nvme-gw show .nvmeof $GROUP || true
  local p; p=$(gwpod)
  if [ -n "$p" ]; then
    kubectl -n "$NS" describe "$p" | tail -30 || true
    kubectl -n "$NS" logs "$p" -c nvmeof-gateway --tail=80 || true
    kubectl -n "$NS" logs "$p" -c nvmeof-gateway --previous --tail=40 2>/dev/null || true
  fi
  local o
  for o in $(kubectl -n "$NS" get pods -l app=rook-ceph-osd -o name) $(kubectl -n "$NS" get pods -l app=rook-ceph-osd-prepare -o name); do
    kubectl -n "$NS" get "$o" -o jsonpath='{.status.phase}' | grep -q Running && [ "$(kubectl -n "$NS" get "$o" -o jsonpath='{.status.containerStatuses[0].ready}')" = true ] && continue
    echo "--- $o"; kubectl -n "$NS" describe "$o" | sed -n '/^Init Containers/,/^Conditions/p' | grep -E '^  [a-z-]+:$|State|Reason|Image:' || true
    kubectl -n "$NS" logs "$o" --all-containers --tail=25 2>&1 | tail -60 || true
  done
  kubectl -n "$NS" logs deploy/rook-ceph-operator --tail=150 | grep -i -E 'nvmeof|error|fail' | tail -60 || true
  cl "nvme list-subsys" 2>/dev/null || true
}

wait_for() { # timeout description command...
  local t=$1 what=$2; shift 2
  local end=$((SECONDS+t)) last=0
  until "$@" >/dev/null 2>&1; do
    [ $SECONDS -ge $end ] && die "timed out after ${t}s waiting for: $what"
    [ $((SECONDS-last)) -ge 120 ] && { last=$SECONDS; log "waiting for: $what"; }
    sleep 5
  done
}

gw_available() { # in the state pool the CR names
  tools ceph nvme-gw show $STATE_POOL $GROUP 2>/dev/null | python3 -c '
import json,sys
gws=json.load(sys.stdin).get("Created Gateways:",[])
sys.exit(0 if len(gws)==1 and gws[0].get("Availability")=="AVAILABLE" else 1)'
}
gw_ready() { [ "$(kubectl -n "$NS" get pods -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$CR" -o jsonpath='{.items[*].status.containerStatuses[*].ready}')" = true ] && cli subsystem list; }

# The initiator shares the node with the OSDs here. While an OSD restarts, the
# namespace's only replica is away and reads of the NVMe device block, and the
# OSD's own start-up scans every block device of the node, so a connected
# device would keep the OSD from ever coming back. Connect only for the checks.
connect_plain() {
  cl "nvme connect -t tcp -a $NODE_IP -s 4420 -n $SUB --hostnqn $HOST_PLAIN --hostid $HOSTID_PLAIN" || return 1
  sleep 5
  DEV=$(cl "for s in /sys/class/nvme-subsystem/*; do [ \"\$(cat \$s/subsysnqn)\" = $SUB ] && ls \$s | grep -E '^nvme[0-9]+n[0-9]+\$' | head -1; done")
  [ -n "$DEV" ] || return 1
  cl "m=\$(cat /sys/block/$DEV/dev); rm -f /dev/qosdev; mknod /dev/qosdev b \${m%:*} \${m#*:}"
}
disconnect_all() { cl "nvme disconnect -n $SUB" >/dev/null 2>&1 || true; }

# ---------------------------------------------------------------- checks
md5_dev() { cl "dd if=/dev/qosdev bs=1M count=256 iflag=direct 2>/dev/null | md5sum | cut -d' ' -f1"; }

# The state every phase must preserve.
check_state() { # label
  local l=$1 fail=0 out
  log "$l: checking gateway state"
  wait_for 900 "$l: gateway pod ready and answering with the client certificate" gw_ready
  wait_for 600 "$l: gateway AVAILABLE in pool $STATE_POOL" gw_available
  kubectl -n "$NS" exec "$(gwpod)" -c nvmeof-gateway -- grep -E '^(pool|name|group|override_hostname|tgt_cmd_extra_args|enable_auth)' /etc/ceph/nvmeof.conf | tee "$OUT/$l-conf.txt"
  grep -q "^pool *= *$STATE_POOL" "$OUT/$l-conf.txt" || { log "$l: FAIL - gateway is not on pool $STATE_POOL"; fail=1; }
  grep -q "^tgt_cmd_extra_args *= *-m 0x3 --interrupt-mode" "$OUT/$l-conf.txt" || { log "$l: FAIL - tgt_cmd_extra_args changed"; fail=1; }
  out=$(tools ceph nvme-gw show $OTHER_POOL $GROUP 2>&1)
  echo "$out" | grep -q '"gw-id"' && { log "$l: FAIL - a gateway registered under pool $OTHER_POOL"; echo "$out"; fail=1; }

  cli --format json subsystem list > "$OUT/$l-subsystems.json"
  grep -q "$SUB" "$OUT/$l-subsystems.json" || { log "$l: FAIL - subsystem lost"; fail=1; }
  cli --format json namespace list --subsystem $SUB > "$OUT/$l-namespaces.json"
  grep -q "\"rbd_image_name\": \"$IMG\"" "$OUT/$l-namespaces.json" || { log "$l: FAIL - namespace lost"; cat "$OUT/$l-namespaces.json"; fail=1; }
  cli --format json listener list --subsystem $SUB > "$OUT/$l-listeners.json"
  grep -q "\"host_name\": \"$NODE_NAME\"" "$OUT/$l-listeners.json" || { log "$l: FAIL - listener of $NODE_NAME lost"; cat "$OUT/$l-listeners.json"; fail=1; }
  cli --format json host list --subsystem $SUB > "$OUT/$l-hosts.json"
  grep -q '"use_dhchap": true' "$OUT/$l-hosts.json" || { log "$l: FAIL - DH-HMAC-CHAP host key lost"; cat "$OUT/$l-hosts.json"; fail=1; }
  cli --format json gw info | tee "$OUT/$l-gwinfo.json" | grep -E '"(hostname|name|version|spdk_version)"' || true
  grep -q "\"hostname\": \"$NODE_NAME\"" "$OUT/$l-gwinfo.json" || { log "$l: FAIL - gateway host name is not $NODE_NAME"; fail=1; }
  kubectl -n "$NS" logs "$(gwpod)" -c nvmeof-gateway | grep -i "No valid encryption key\|Failed to decrypt\|decrypt.*fail" && { log "$l: FAIL - gateway cannot use its encryption key"; fail=1; }

  # the listener is really there: the initiator can connect to it
  local end=$((SECONDS+300))
  until connect_plain; do
    [ $SECONDS -ge $end ] && { log "$l: FAIL - initiator cannot connect to the gateway"; cl "nvme list-subsys"; fail=1; break; }
    disconnect_all; sleep 10
  done
  local m; m=$(md5_dev)
  if [ "$m" = "$MD5" ]; then log "$l: data intact ($m)"; else log "$l: FAIL - data changed: $m, expected $MD5"; fail=1; fi
  cl "dd if=/dev/zero of=/dev/qosdev bs=1M count=8 seek=512 oflag=direct 2>&1 | tail -1" || { log "$l: FAIL - write failed"; fail=1; }

  # a host that must authenticate can still do so: its stored key is still readable
  if [ "$KEYED_CONNECT" = yes ]; then
    if cl "nvme connect -t tcp -a $NODE_IP -s 4420 -n $SUB --hostnqn $HOST_KEYED --hostid 00000000-0000-4000-8000-00000000a001 --dhchap-secret '$DHKEY'" >/dev/null 2>&1; then
      log "$l: host with the DH-HMAC-CHAP key authenticated"
      cl "for c in /sys/class/nvme/nvme*; do [ \"\$(cat \$c/hostnqn 2>/dev/null)\" = $HOST_KEYED ] && nvme disconnect -d \${c##*/}; done" >/dev/null 2>&1 || true
    else
      log "$l: FAIL - host with the DH-HMAC-CHAP key can no longer connect"; fail=1
    fi
  fi

  disconnect_all

  # the rest of the cluster
  tools ceph mgr module ls --format json | python3 -c 'import json,sys; d=json.load(sys.stdin); sys.exit(0 if "rook" in d.get("enabled_modules",[]) else 1)' \
    || { log "$l: FAIL - rook mgr module is not enabled"; fail=1; }
  tools ceph orch status 2>&1 | tee "$OUT/$l-orch.txt" | head -3
  grep -q "Backend: rook" "$OUT/$l-orch.txt" || { log "$l: FAIL - orchestrator backend is not rook"; fail=1; }
  tools ceph nfs cluster info my-nfs > "$OUT/$l-nfs-info.txt" 2>&1 || { log "$l: FAIL - ceph nfs cluster info"; cat "$OUT/$l-nfs-info.txt"; fail=1; }
  [ "$(kubectl -n "$NS" get deploy -l app=rook-ceph-nfs,ceph_nfs=my-nfs -o jsonpath='{.items[0].status.readyReplicas}')" = 1 ] || { log "$l: FAIL - NFS server not ready"; fail=1; }
  if [ "$NFS15_OK" = yes ]; then
    local e15=$((SECONDS+300))
    until [ "$(kubectl -n "$NS" get deploy -l app=rook-ceph-nfs,ceph_nfs=nfs-v15 -o jsonpath='{.items[0].status.readyReplicas}')" = 1 ]; do
      [ $SECONDS -ge $e15 ] && { log "$l: FAIL - NFS server on the separate image not ready"; kubectl -n "$NS" logs -l app=rook-ceph-nfs,ceph_nfs=nfs-v15 -c nfs-ganesha --tail=30; fail=1; break; }
      sleep 5
    done
    kubectl -n "$NS" exec deploy/rook-ceph-nfs-nfs-v15-a -c nfs-ganesha -- ganesha.nfsd -v 2>&1 | head -1
    kubectl -n "$NS" get deploy rook-ceph-nfs-nfs-v15-a -o jsonpath='{.spec.template.spec.containers[0].image}{"\n"}' | grep -q "${GANESHA_IMAGE##*@}" || { log "$l: FAIL - NFS server image was changed"; fail=1; }
  fi
  [ "$(kubectl -n "$NS" get deploy -l app=rook-ceph-mds -o jsonpath='{.items[0].status.readyReplicas}')" = 1 ] || { log "$l: FAIL - MDS not ready"; fail=1; }
  tools ceph versions | tee "$OUT/$l-versions.json" | tr -d '\n '; echo
  tools ceph health detail | head -12
  [ $fail = 0 ] || die "$l: state not preserved"
  log "$l: PASS"
}

# ---------------------------------------------------------------- phase 0
NODE_IP=$(kubectl get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')
NODE_NAME=$(kubectl get nodes -o jsonpath='{.items[0].metadata.name}')
log "phase 0: production-like setup on the old versions (node $NODE_NAME $NODE_IP)"
kubectl -n "$NS" get deploy rook-ceph-operator -o jsonpath='{.spec.template.spec.containers[0].image}{"\n"}'
kubectl -n "$NS" get cephcluster -o jsonpath='{.items[0].spec.cephVersion.image}{"\n"}'

if ! sudo modprobe nvme_tcp; then
  log "installing linux-modules-extra-$(uname -r)"
  sudo apt-get update -qq >/dev/null
  sudo apt-get install -y -qq "linux-modules-extra-$(uname -r)" >/dev/null || true
  sudo modprobe nvme_tcp || { log "FAIL - no nvme_tcp module ($(uname -r))"; exit 1; }
fi
sudo modprobe nvme_auth 2>/dev/null || true

d=$(mktemp -d)  # throwaway test certificates, kept out of the uploaded artifact
for n in server client; do
  san=""; [ $n = server ] && san="-addext subjectAltName=IP:$NODE_IP"
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 \
    -subj "/CN=nvmeof-$n" -addext "basicConstraints=critical,CA:TRUE" $san \
    -keyout "$d/$n.key" -out "$d/$n.crt" 2>/dev/null
done
kubectl -n "$NS" create secret generic rook-ceph-nvmeof-$CR-mtls \
  --from-file="$d/server.key" --from-file="$d/server.crt" --from-file="$d/client.key" --from-file="$d/client.crt" || exit 1

kubectl apply -f - <<YAML || exit 1
apiVersion: ceph.rook.io/v1
kind: CephBlockPool
metadata: {name: $STATE_POOL, namespace: $NS}
spec:
  failureDomain: osd
  replicated: {size: 1, requireSafeReplicaSize: false}
---
apiVersion: ceph.rook.io/v1
kind: CephBlockPool
metadata: {name: $DATA_POOL, namespace: $NS}
spec:
  failureDomain: osd
  replicated: {size: 1, requireSafeReplicaSize: false}
---
apiVersion: ceph.rook.io/v1
kind: CephBlockPool
metadata: {name: builtin-nfs, namespace: $NS}
spec:
  name: .nfs
  failureDomain: osd
  replicated: {size: 1, requireSafeReplicaSize: false}
---
apiVersion: ceph.rook.io/v1
kind: CephFilesystem
metadata: {name: myfs, namespace: $NS}
spec:
  metadataPool:
    failureDomain: osd
    replicated: {size: 1, requireSafeReplicaSize: false}
  dataPools:
    - name: replicated
      failureDomain: osd
      replicated: {size: 1, requireSafeReplicaSize: false}
  metadataServer: {activeCount: 1, activeStandby: false}
---
apiVersion: ceph.rook.io/v1
kind: CephNFS
metadata: {name: my-nfs, namespace: $NS}
spec:
  server: {active: 1}
---
apiVersion: ceph.rook.io/v1
kind: CephNFS
metadata: {name: nfs-v15, namespace: $NS}
spec:
  server: {active: 1, image: "$GANESHA_IMAGE"}
YAML
for p in $STATE_POOL $DATA_POOL builtin-nfs; do
  kubectl -n "$NS" wait cephblockpool/$p --for=jsonpath='{.status.phase}'=Ready --timeout=600s || die "pool $p"
done

kubectl apply -f - <<YAML || exit 1
apiVersion: ceph.rook.io/v1
kind: CephNVMeOFGateway
metadata: {name: $CR, namespace: $NS}
spec:
  image: $NVMEOF_IMAGE
  pool: $STATE_POOL
  group: $GROUP
  instances: 1
  hostNetwork: true
  nvmeofConfig:
    gateway:
      enable_auth: "True"
      prometheus_exporter_ssl: "False"
    spdk:
      tgt_cmd_extra_args: "-m 0x3 --interrupt-mode"
YAML
wait_for 900 "gateway pod ready" gw_ready
kubectl -n "$NS" get secret rook-ceph-nvmeof-$CR-encryption-key -o jsonpath='{.metadata.name}{"\n"}' || die "old operator made no encryption key secret"

tools rbd create --size 2G $DATA_POOL/$IMG || die "rbd create"
cli subsystem add --subsystem $SUB --no-group-append | tail -1
# what the Cinder driver does: a listener under the host name the gateway reports
GWHOST=$(cli --format json gw info | python3 -c 'import json,sys; t=sys.stdin.read(); print(json.loads(t[t.find("{"):])["hostname"])')
log "gateway reports host name $GWHOST"
[ "$GWHOST" = "$NODE_NAME" ] || die "expected the gateway to report the node name $NODE_NAME"
cli listener add --subsystem $SUB --host-name "$GWHOST" --traddr $NODE_IP --trsvcid 4420 | tail -1
cli namespace add --subsystem $SUB --rbd-pool $DATA_POOL --rbd-image $IMG | tail -1
DHKEY=$(python3 -c 'import os,base64,zlib,struct;k=os.urandom(32);print("DHHC-1:00:"+base64.b64encode(k+struct.pack("<I",zlib.crc32(k))).decode()+":")')
cli host add --subsystem $SUB --host-nqn $HOST_KEYED --dhchap-key "'$DHKEY'" | tail -1
cli host add --subsystem $SUB --host-nqn $HOST_PLAIN | tail -1
wait_for 600 "gateway AVAILABLE in pool $STATE_POOL" gw_available

kubectl -n "$NS" apply -f - <<YAML
apiVersion: v1
kind: Pod
metadata: {name: nvme-client, namespace: $NS}
spec:
  hostNetwork: true
  hostPID: true
  restartPolicy: Never
  containers:
    - name: c
      image: alpine:3.21
      command: ["sh", "-c", "apk add --no-cache nvme-cli >/dev/null && touch /ready && sleep 86400"]
      securityContext: {privileged: true}
      volumeMounts:
        - {name: sys, mountPath: /sys}
  volumes:
    - {name: sys, hostPath: {path: /sys}}
YAML
wait_for 300 "client pod" kubectl -n "$NS" exec nvme-client -- test -f /ready
cl "m=\$(cat /sys/class/misc/nvme-fabrics/dev); [ -e /dev/nvme-fabrics ] || mknod /dev/nvme-fabrics c \${m%:*} \${m#*:}" || die "no nvme-fabrics device"

# does this kernel do in-band authentication at all?
KEYED_CONNECT=no
if cl "nvme connect -t tcp -a $NODE_IP -s 4420 -n $SUB --hostnqn $HOST_KEYED --hostid 00000000-0000-4000-8000-00000000a001 --dhchap-secret '$DHKEY'" >"$OUT/keyed-connect.txt" 2>&1; then
  KEYED_CONNECT=yes
  cl "for c in /sys/class/nvme/nvme*; do [ \"\$(cat \$c/hostnqn 2>/dev/null)\" = $HOST_KEYED ] && nvme disconnect -d \${c##*/}; done" >/dev/null 2>&1 || true
  # and without the key it must be refused
  if cl "nvme connect -t tcp -a $NODE_IP -s 4420 -n $SUB --hostnqn $HOST_KEYED --hostid 00000000-0000-4000-8000-00000000a001" >/dev/null 2>&1; then
    die "the keyed host connected without its key"
  fi
  log "kernel initiator authenticates with DH-HMAC-CHAP; without the key it is refused"
else
  log "WARNING - this kernel cannot connect with a DH-HMAC-CHAP key, only the stored key is checked: $(tail -1 "$OUT/keyed-connect.txt")"
fi

connect_plain || die "nvme connect"
cl "dd if=/dev/urandom of=/dev/qosdev bs=1M count=256 oflag=direct 2>&1 | tail -1" || die "initial write"
MD5=$(md5_dev); log "device $DEV, md5 of the first 256M: $MD5"
disconnect_all

# the NFS server on the separate image: checked later only if it runs here
e=$((SECONDS+420))
until [ "$(kubectl -n "$NS" get deploy -l app=rook-ceph-nfs,ceph_nfs=nfs-v15 -o jsonpath='{.items[0].status.readyReplicas}' 2>/dev/null)" = 1 ]; do
  [ $SECONDS -ge $e ] && break; sleep 5
done
if [ "$(kubectl -n "$NS" get deploy -l app=rook-ceph-nfs,ceph_nfs=nfs-v15 -o jsonpath='{.items[0].status.readyReplicas}' 2>/dev/null)" = 1 ]; then
  NFS15_OK=yes; log "NFS server on $GANESHA_IMAGE is ready"
else
  log "WARNING - NFS server on the separate image does not start on the old versions either, not checked further"
  kubectl -n "$NS" get pods -l app=rook-ceph-nfs -o wide; kubectl -n "$NS" logs -l app=rook-ceph-nfs,ceph_nfs=nfs-v15 -c nfs-ganesha --tail=20 || true
fi

check_state old

# ---------------------------------------------------------------- phase 1
log "phase 1: Ceph -> $NEW_CEPH_IMAGE (Rook unchanged)"
kubectl -n "$NS" patch cephcluster my-cluster --type merge -p "{\"spec\":{\"cephVersion\":{\"image\":\"$NEW_CEPH_IMAGE\"}}}" || exit 1
ceph_all_new() {
  tools ceph versions | python3 -c '
import json,sys
o=json.load(sys.stdin)["overall"]
sys.exit(0 if len(o)==1 and "20.2.5" in next(iter(o)) else 1)' && \
  [ "$(kubectl -n "$NS" get cephcluster my-cluster -o jsonpath='{.status.phase}')" = Ready ] && \
  ! kubectl -n "$NS" get deploy -o jsonpath='{range .items[*]}{.spec.template.spec.containers[0].image}{"\n"}{end}' | grep -q 'v20.2.4-fivetime'
}
wait_for 1500 "every daemon on 20.2.5" ceph_all_new
sleep 30
check_state ceph-20.2.5
tools ceph crash ls 2>&1 | tail -5

# ---------------------------------------------------------------- phase 2
log "phase 2: Rook -> $NEW_ROOK_IMAGE"
OLDPOD=$(gwpod)
# the encryption key moves from a per-CR name to a per-group name
kubectl -n "$NS" get secret rook-ceph-nvmeof-$CR-encryption-key -o json | python3 -c '
import json,sys
s=json.load(sys.stdin); g=sys.argv[1]
print(json.dumps({"apiVersion":"v1","kind":"Secret","type":"Opaque",
  "metadata":{"name":"rook-ceph-nvmeof-group-%s-encryption-key"%g,"namespace":s["metadata"]["namespace"],
              "labels":{"app":"rook-ceph-nvmeof"},"annotations":{"ceph.rook.io/nvmeof-group":g}},
  "data":s["data"]}))' $GROUP | kubectl apply -f - || die "copying the encryption key"
kubectl -n "$NS" scale deploy/rook-ceph-operator --replicas=0
kubectl -n "$NS" wait --for=delete pod -l app=rook-ceph-operator --timeout=180s || true
( cd deploy/examples && kubectl apply --server-side --force-conflicts -f crds.yaml -f common.yaml -f csi-operator.yaml ) > "$OUT/apply-new.txt" 2>&1 || { tail -30 "$OUT/apply-new.txt"; die "applying the new CRDs and common resources"; }
[ "$(kubectl -n "$NS" get cephnvmeofgateway $CR -o jsonpath='{.spec.pool}')" = $STATE_POOL ] || die "spec.pool did not survive the new CRD"
# keep the node host name the listeners are stored under
kubectl -n "$NS" patch cephnvmeofgateway $CR --type merge -p '{"spec":{"nvmeofConfig":{"gateway":{"override_hostname":""}}}}' || die "patching the gateway CR"
sed -i "s|image: docker.io/rook/ceph:.*|image: $NEW_ROOK_IMAGE|; s|ROOK_LOG_LEVEL:.*|ROOK_LOG_LEVEL: DEBUG|" deploy/examples/operator.yaml
kubectl apply --server-side --force-conflicts -f deploy/examples/operator.yaml > "$OUT/apply-operator.txt" 2>&1 || { tail -20 "$OUT/apply-operator.txt"; die "applying the new operator"; }
kubectl -n "$NS" scale deploy/rook-ceph-operator --replicas=1
kubectl -n "$NS" rollout status deploy/rook-ceph-operator --timeout=300s || die "new operator did not start"

rook_all_new() {
  [ "$(kubectl -n "$NS" get cephcluster my-cluster -o jsonpath='{.status.phase}')" = Ready ] && \
  [ -z "$(kubectl -n "$NS" get deploy -l rook_cluster=$NS -o jsonpath='{range .items[*]}{.metadata.name}={.metadata.labels.rook-version}{"\n"}{end}' | grep -v "=$NEW_ROOK_VERSION\$")" ] && \
  [ -n "$(gwpod)" ] && [ "$(gwpod)" != "$OLDPOD" ] && \
  [ "$(kubectl -n "$NS" get deploy -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$CR" -o jsonpath='{.items[0].metadata.labels.rook-version}')" = "$NEW_ROOK_VERSION" ]
}
wait_for 2400 "every deployment at rook-version $NEW_ROOK_VERSION and a new gateway pod" rook_all_new
kubectl -n "$NS" get deploy -L rook-version
sleep 30
check_state rook-1.21.4
kubectl -n "$NS" get deploy -l "app=rook-ceph-nvmeof" -o jsonpath='{.items[0].spec.strategy.type}{"\n"}'
kubectl -n "$NS" get deploy -l "app=rook-ceph-nvmeof" -o jsonpath='{.items[0].spec.template.spec.volumes[*].secret.secretName}{"\n"}'
kubectl -n "$NS" get deploy -l "app=rook-ceph-nvmeof" -o jsonpath='{.items[0].spec.template.spec.volumes[*].secret.secretName}' | grep -q "rook-ceph-nvmeof-group-$GROUP-encryption-key" || die "gateway does not mount the per-group key"

# a second restart on the new version: the preStop deregistration must not lose anything
log "phase 3: restart the gateway once more on the new version"
OLDPOD=$(gwpod)
kubectl -n "$NS" delete "$OLDPOD" --wait=true --timeout=180s
wait_for 600 "replacement gateway pod" sh -c "[ -n \"\$(kubectl -n $NS get pods -l app=rook-ceph-nvmeof -o name | head -1)\" ] && [ \"\$(kubectl -n $NS get pods -l app=rook-ceph-nvmeof -o name | head -1)\" != \"$OLDPOD\" ]"
sleep 20
check_state restart-on-new

disconnect_all

# ---------------------------------------------------------------- phase 4
# Move the group's state from the pool the CR names to .nvmeof, the pool
# upstream v1.21 always uses. All gateways of the group are down meanwhile.
log "phase 4: move the gateway state from $STATE_POOL to .nvmeof"
OLD_POOL=$STATE_POOL
kubectl apply -f - <<YAML || die "creating the .nvmeof pool"
apiVersion: ceph.rook.io/v1
kind: CephBlockPool
metadata:
  name: builtin-nvmeof
  namespace: $NS
spec:
  name: .nvmeof
  failureDomain: osd
  replicated:
    size: 1
    requireSafeReplicaSize: false
YAML
wait_for 600 ".nvmeof pool ready" sh -c "[ \"\$(kubectl -n $NS get cephblockpool builtin-nvmeof -o jsonpath='{.status.phase}')\" = Ready ]"
wait_for 300 ".nvmeof pool has an application" sh -c "kubectl -n $NS exec deploy/rook-ceph-tools -- ceph osd pool application get .nvmeof | grep -q '\"'"
tools ceph osd pool application get .nvmeof | tr -d '\n '; echo
STATE_OBJ=nvmeof.$GROUP.state
omap_sum() { tools rados -p "$1" listomapvals $STATE_OBJ | md5sum | cut -d' ' -f1; }
kubectl -n "$NS" scale deploy/rook-ceph-operator --replicas=0
kubectl -n "$NS" wait --for=delete pod -l app=rook-ceph-operator --timeout=180s || true
GWDEPLOYS=$(kubectl -n "$NS" get deploy -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$CR" -o name)
# An initiator stays connected through the move, the way a host with a mounted
# volume would: long controller loss timeout, one write a second.
cl "nvme connect -t tcp -a $NODE_IP -s 4420 -n $SUB --hostnqn $HOST_PLAIN --hostid $HOSTID_PLAIN --ctrl-loss-tmo 1800 --reconnect-delay 5" || die "nvme connect before the move"
sleep 5
DEV=$(cl "for s in /sys/class/nvme-subsystem/*; do [ \"\$(cat \$s/subsysnqn)\" = $SUB ] && ls \$s | grep -E '^nvme[0-9]+n[0-9]+\$' | head -1; done")
[ -n "$DEV" ] || die "no device before the move"
cl "m=\$(cat /sys/block/$DEV/dev); rm -f /dev/qosdev; mknod /dev/qosdev b \${m%:*} \${m#*:}"
cl "rm -f /tmp/io.log; nohup sh -c 'while :; do if dd if=/dev/zero of=/dev/qosdev bs=1M count=1 seek=700 oflag=direct 2>/dev/null; then echo ok \$(date +%s); else echo ERR \$(date +%s); fi >> /tmp/io.log; sleep 1; done' >/dev/null 2>&1 &"
sleep 10
[ "$(cl "grep -c ok /tmp/io.log")" -ge 5 ] || die "the writer does not write before the move"
T0=$SECONDS
kubectl -n "$NS" scale $GWDEPLOYS --replicas=0 || die "stopping the gateways"
kubectl -n "$NS" wait --for=delete pod -l "app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$CR" --timeout=300s || die "gateway pods did not stop"
tools ceph nvme-gw show $OLD_POOL $GROUP | tee "$OUT/migrate-old-map-after-stop.json" | grep -E 'num gws|gw-id' || true
# the preStop hook deregisters each gateway; do it here for any that is left
for g in $(python3 -c 'import json,sys; print(" ".join(x["gw-id"] for x in json.load(open(sys.argv[1])).get("Created Gateways:",[])))' "$OUT/migrate-old-map-after-stop.json"); do
  log "gateway $g still registered under $OLD_POOL, deleting it"
  tools ceph nvme-gw delete "$g" $OLD_POOL $GROUP || die "nvme-gw delete $g"
done
[ "$(tools rados -p $OLD_POOL listwatchers $STATE_OBJ | wc -l)" = 0 ] || die "the state object still has watchers"
tools rados -p .nvmeof stat $STATE_OBJ >/dev/null 2>&1 && die "a state object already exists in .nvmeof"
SUM_OLD=$(omap_sum $OLD_POOL); KEYS_OLD=$(tools rados -p $OLD_POOL listomapkeys $STATE_OBJ | wc -l)
tools rados -p $OLD_POOL cp $STATE_OBJ $STATE_OBJ --target-pool .nvmeof || die "copying the state object"
SUM_NEW=$(omap_sum .nvmeof); KEYS_NEW=$(tools rados -p .nvmeof listomapkeys $STATE_OBJ | wc -l)
log "state object: $KEYS_OLD keys in $OLD_POOL, $KEYS_NEW keys in .nvmeof"
[ "$KEYS_OLD" -gt 3 ] && [ "$SUM_OLD" = "$SUM_NEW" ] || die "the copy of the state object differs ($SUM_OLD / $SUM_NEW)"
kubectl -n "$NS" patch cephnvmeofgateway $CR --type json -p '[{"op":"remove","path":"/spec/pool"}]' || die "removing spec.pool"
kubectl -n "$NS" scale deploy/rook-ceph-operator --replicas=1
STATE_POOL=.nvmeof OTHER_POOL=$OLD_POOL
wait_for 900 "gateway deployment on pool .nvmeof" sh -c "kubectl -n $NS get deploy -l app=rook-ceph-nvmeof,app.kubernetes.io/part-of=$CR -o jsonpath='{.items[0].spec.template.spec.containers[0].env[?(@.name==\"POOL_NAME\")].value}' | grep -qx .nvmeof"
wait_for 900 "gateway AVAILABLE under .nvmeof" gw_available
log "gateways were down for about $((SECONDS-T0))s"
# the connected initiator must resume by itself
N0=$(cl "grep -c ok /tmp/io.log")
wait_for 600 "the connected initiator writing again" sh -c "[ \"\$(kubectl -n $NS exec nvme-client -- grep -c ok /tmp/io.log)\" -gt $((N0+5)) ]"
cl "pkill -f io.log ; true" >/dev/null 2>&1 || true
cl "cat /tmp/io.log" > "$OUT/migrate-io.log"
python3 - "$OUT/migrate-io.log" <<'PY' || die "the connected initiator saw I/O errors across the move"
import sys
rows=[l.split() for l in open(sys.argv[1]) if l.strip()]
ok=[int(t) for k,t in rows if k=="ok"]; err=[t for k,t in rows if k=="ERR"]
gap=max(b-a for a,b in zip(ok,ok[1:]))
print("writer: %d writes, %d errors, longest pause %ds" % (len(ok), len(err), gap))
sys.exit(1 if err else 0)
PY
cl "nvme list-subsys" | grep -E "traddr|$SUB" | head -4
m=$(md5_dev); [ "$m" = "$MD5" ] || die "data changed across the move for the connected initiator: $m"
log "connected initiator resumed without errors, data intact"
disconnect_all
tools ceph nvme-gw show .nvmeof $GROUP | grep -E '"gw-id"|anagrp-id|Availability|ana states'
sleep 20
check_state migrated
[ "$(omap_sum $OLD_POOL)" = "$SUM_OLD" ] || die "the old state object was modified after the move"
log "old state object in $OLD_POOL untouched"

# ---------------------------------------------------------------- phase 5
if [ -n "$NOPOOL_ROOK_IMAGE" ]; then
  log "phase 5: operator without the spec.pool patch ($NOPOOL_ROOK_IMAGE)"
  OLDPOD=$(gwpod)
  git fetch -q origin "$NOPOOL_REF" || die "fetching $NOPOOL_REF"
  git show FETCH_HEAD:deploy/examples/crds.yaml > "$OUT/crds-nopool.yaml"
  grep -q 'nvmeof metadata pool\|state pool' "$OUT/crds-nopool.yaml" && log "note: the CRD file still mentions a pool"
  kubectl -n "$NS" scale deploy/rook-ceph-operator --replicas=0
  kubectl -n "$NS" wait --for=delete pod -l app=rook-ceph-operator --timeout=180s || true
  kubectl apply --server-side --force-conflicts -f "$OUT/crds-nopool.yaml" > "$OUT/apply-crds-nopool.txt" 2>&1 || { tail -20 "$OUT/apply-crds-nopool.txt"; die "applying the CRDs without spec.pool"; }
  kubectl get crd cephnvmeofgateways.ceph.rook.io -o json | python3 -c 'import json,sys; p=json.load(sys.stdin)["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"]["properties"]; sys.exit(1 if "pool" in p else 0)' || die "the CRD still has spec.pool"
  kubectl -n "$NS" set image deploy/rook-ceph-operator rook-ceph-operator="$NOPOOL_ROOK_IMAGE" || die "setting the operator image"
  kubectl -n "$NS" scale deploy/rook-ceph-operator --replicas=1
  kubectl -n "$NS" rollout status deploy/rook-ceph-operator --timeout=300s || die "operator without the patch did not start"
  # let it reconcile the gateway at least once
  wait_for 600 "the operator reconciling the gateway" sh -c "kubectl -n $NS logs deploy/rook-ceph-operator | grep -q 'ceph nvmeof gateway service running'"
  sleep 60
  if [ "$(gwpod)" = "$OLDPOD" ]; then log "gateway pod was not restarted by the operator change"; else log "NOTE - the gateway pod was replaced: $OLDPOD -> $(gwpod)"; fi
  check_state nopool-operator
  kubectl -n "$NS" logs deploy/rook-ceph-operator | grep -E ' E \| ' | grep -i nvmeof | tail -5 || true
fi
log "ALL PASS"
