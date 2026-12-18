/*
Copyright 2018 The Rook Authors. All rights reserved.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package nfs

import (
	"fmt"

	"github.com/pkg/errors"
	cephv1 "github.com/rook/rook/pkg/apis/ceph.rook.io/v1"
	cephclient "github.com/rook/rook/pkg/daemon/ceph/client"
	cephconfig "github.com/rook/rook/pkg/operator/ceph/config"
	"github.com/rook/rook/pkg/operator/ceph/config/keyring"
	"github.com/rook/rook/pkg/operator/ceph/controller"
	"github.com/rook/rook/pkg/operator/ceph/version"
	"github.com/rook/rook/pkg/operator/k8sutil"
	"github.com/rook/rook/pkg/util/log"
	apps "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	// AppName is the name of the app
	AppName               = "rook-ceph-nfs"
	ganeshaContainerName  = "nfs-ganesha"
	ganeshaConfigVolume   = "ganesha-config"
	ganeshaPid            = "/var/run/ganesha/ganesha.pid"
	nfsGaneshaMetricsPort = 9587

	dbusContainerName = "dbus-daemon"

	waitForDbusScript = `for i in $(seq 120); do
  dbus-send --system --print-reply --reply-timeout=1000 --dest=org.freedesktop.DBus / org.freedesktop.DBus.GetId >/dev/null 2>&1 && exit 0
  sleep 0.5
done
echo "dbus-daemon does not answer"; exit 1`

	clusterMembersContainerName = "cluster-members"
	// Gives each Ganesha the addresses of all servers of the CephNFS for cluster QoS: when they
	// change, when Ganesha has restarted (it has only itself in the list then, and a new name on
	// the bus), and from time to time in any case.
	// The shell is the first process of the container, and the kernel hands such a process
	// only the signals it has asked for. Without the trap the container outlives Ganesha by the
	// whole termination grace period, and the next pod of the server cannot start until then.
	// The sleeps run in the background so that the trap is not held up by them.
	clusterMembersScript = `trap 'exit 0' TERM INT
last=""; owner=""; sent=0
while true; do
  ips=$( (getent ahosts "$MEMBERS_DNS" | awk '{print $1}'; echo "$POD_IP") | sort -u | paste -sd, -)
  now=$(date +%s)
  cur=$(dbus-send --system --print-reply --reply-timeout=5000 --dest=org.freedesktop.DBus /org/freedesktop/DBus org.freedesktop.DBus.GetNameOwner string:org.ganesha.nfsd 2>/dev/null | awk '/string/ {print $2}')
  if [ -n "$cur" ] && { [ "$ips" != "$last" ] || [ "$cur" != "$owner" ] || [ $((now - sent)) -ge 30 ]; }; then
    out=$(dbus-send --system --print-reply --reply-timeout=5000 --dest=org.ganesha.nfsd /org/ganesha/nfsd/admin org.ganesha.nfsd.admin.SetClusterMembers "array:string:$ips" 2>&1)
    case "$out" in
    *"boolean true"*) { [ "$ips" = "$last" ] && [ "$cur" = "$owner" ]; } || echo "cluster members: $ips"; last="$ips"; owner="$cur"; sent=$now ;;
    *) echo "cluster members not set: $(echo "$out" | tr -s ' \n' ' ' | cut -c1-200)"; sleep 3 & wait $! ;;
    esac
  fi
  sleep 2 & wait $!
done`
)

// clusterMembersServiceName is the headless service whose addresses are the pods of all servers
// of the CephNFS.
func clusterMembersServiceName(nfs *cephv1.CephNFS) string {
	return instanceName(nfs, "members")
}

func (r *ReconcileCephNFS) generateClusterMembersService(nfs *cephv1.CephNFS) *v1.Service {
	selector := map[string]string{
		k8sutil.AppAttr:     AppName,
		CephNFSNameLabelKey: nfs.Name,
	}
	return &v1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      clusterMembersServiceName(nfs),
			Namespace: nfs.Namespace,
			Labels:    selector,
		},
		Spec: v1.ServiceSpec{
			ClusterIP: v1.ClusterIPNone,
			// A server that is not ready yet takes part in the limits all the same.
			PublishNotReadyAddresses: true,
			Selector:                 selector,
			Ports: []v1.ServicePort{
				{
					Name:       "cluster-qos",
					Port:       nfs.Spec.Server.ClusterQoSPort,
					TargetPort: intstr.FromInt(int(nfs.Spec.Server.ClusterQoSPort)),
					Protocol:   v1.ProtocolTCP,
				},
			},
		},
	}
}

// reconcileClusterMembersService creates the headless service of cluster QoS, or removes it when
// the CephNFS no longer has cluster QoS.
func (r *ReconcileCephNFS) reconcileClusterMembersService(nfs *cephv1.CephNFS) error {
	if nfs.Spec.Server.ClusterQoSPort == 0 {
		err := r.context.Clientset.CoreV1().Services(nfs.Namespace).Delete(r.opManagerContext, clusterMembersServiceName(nfs), metav1.DeleteOptions{})
		if err != nil && !kerrors.IsNotFound(err) {
			return errors.Wrap(err, "failed to delete the cluster members service")
		}
		return nil
	}

	s := r.generateClusterMembersService(nfs)
	if err := controllerutil.SetControllerReference(nfs, s, r.scheme); err != nil {
		return errors.Wrapf(err, "failed to set owner reference to service %q", s.Name)
	}
	if _, err := k8sutil.CreateOrUpdateService(r.opManagerContext, r.context.Clientset, nfs.Namespace, s); err != nil {
		return errors.Wrap(err, "failed to create or update the cluster members service")
	}
	return nil
}

func (r *ReconcileCephNFS) clusterMembersContainer(nfs *cephv1.CephNFS) v1.Container {
	_, dbusMount := dbusVolumeAndMount()

	return v1.Container{
		Name:            clusterMembersContainerName,
		Command:         []string{"bash", "-c", clusterMembersScript},
		Image:           r.GetNFSImage(nfs),
		ImagePullPolicy: r.GetNFSImagePullPolicy(nfs),
		VolumeMounts:    []v1.VolumeMount{dbusMount},
		Env: []v1.EnvVar{
			{Name: "POD_IP", ValueFrom: &v1.EnvVarSource{FieldRef: &v1.ObjectFieldSelector{FieldPath: "status.podIP"}}},
			{Name: "MEMBERS_DNS", Value: fmt.Sprintf("%s.%s.svc", clusterMembersServiceName(nfs), nfs.Namespace)},
		},
		// It runs getent and dbus-send every two seconds; the resources of the server are not for it.
		Resources: v1.ResourceRequirements{
			Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("10m"), v1.ResourceMemory: resource.MustParse("16Mi")},
			Limits:   v1.ResourceList{v1.ResourceMemory: resource.MustParse("64Mi")},
		},
		SecurityContext: controller.DefaultContainerSecurityContext(),
	}
}

func (r *ReconcileCephNFS) generateCephNFSService(nfs *cephv1.CephNFS, cfg daemonConfig) *v1.Service {
	labels := getLabels(nfs, cfg.ID, true)
	nfsPort := nfs.GetPort()

	svc := &v1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      instanceName(nfs, cfg.ID),
			Namespace: nfs.Namespace,
			Labels:    labels,
		},
		Spec: v1.ServiceSpec{
			Selector: labels,
			Ports: []v1.ServicePort{
				{
					Name:       "nfs",
					Port:       nfsPort,
					TargetPort: intstr.FromInt(int(nfsPort)),
					Protocol:   v1.ProtocolTCP,
				},
				{
					Name:       "nfs-metrics",
					Port:       nfsGaneshaMetricsPort,
					TargetPort: intstr.FromInt(int(nfsGaneshaMetricsPort)),
					Protocol:   v1.ProtocolTCP,
				},
			},
		},
	}

	hostNetwork := nfs.IsHostNetwork(r.cephClusterSpec)
	if hostNetwork {
		svc.Spec.ClusterIP = v1.ClusterIPNone
	}

	return svc
}

func (r *ReconcileCephNFS) createCephNFSService(nfs *cephv1.CephNFS, cfg daemonConfig) error {
	s := r.generateCephNFSService(nfs, cfg)
	nsName := controller.NsName(nfs.Namespace, nfs.Name)

	// Set owner ref to the parent object
	err := controllerutil.SetControllerReference(nfs, s, r.scheme)
	if err != nil {
		return errors.Wrapf(err, "failed to set owner reference to ceph nfs %q", s)
	}

	// Update the svc if it already exists so a changed spec.server.port takes effect.
	svc, err := k8sutil.CreateOrUpdateService(r.opManagerContext, r.context.Clientset, nfs.Namespace, s)
	if err != nil {
		return errors.Wrap(err, "failed to create or update ganesha service")
	}

	log.NamedInfo(nsName, logger, "ceph nfs service running at %s:%d", svc.Spec.ClusterIP, nfs.GetPort())
	return nil
}

func (r *ReconcileCephNFS) makeDeployment(nfs *cephv1.CephNFS, cfg daemonConfig) (*apps.Deployment, error) {
	resourceName := instanceName(nfs, cfg.ID)
	deployment := &apps.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      resourceName,
			Namespace: nfs.Namespace,
			Labels:    getLabels(nfs, cfg.ID, true),
		},
	}

	// If host network is defined on Spec.Server.HostNetwork, use it.
	// else default to whatever the cluster has defined
	hostNetwork := nfs.IsHostNetwork(r.cephClusterSpec)

	k8sutil.AddRookVersionLabelToDeployment(deployment)
	controller.AddCephVersionLabelToDeployment(r.clusterInfo.CephVersion, deployment)
	nfs.Spec.Server.Annotations.ApplyToObjectMeta(&deployment.ObjectMeta)
	nfs.Spec.Server.Labels.ApplyToObjectMeta(&deployment.ObjectMeta)

	cephConfigVol, _ := cephConfigVolumeAndMount()
	cephOverrideVol, _ := controller.ConfigOverrideConfigMapVolumeAndMount()
	nfsConfigVol, _ := nfsConfigVolumeAndMount(cfg.ConfigConfigMap)
	dbusVol, _ := dbusVolumeAndMount()
	podSpec := v1.PodSpec{
		InitContainers: []v1.Container{
			r.connectionConfigInitContainer(nfs, cfg.ID),
		},
		Containers: []v1.Container{
			r.daemonContainer(nfs, cfg),
			r.dbusContainer(nfs), // dbus sidecar
		},
		RestartPolicy: v1.RestartPolicyAlways,
		Volumes: []v1.Volume{
			// The init container combines cluster overrides with NFS client connection settings.
			cephConfigVol,
			cephOverrideVol,
			keyring.Volume().Resource(resourceName),
			nfsConfigVol,
			dbusVol,
		},
		HostNetwork:       hostNetwork,
		PriorityClassName: nfs.Spec.Server.PriorityClassName,
		// for kerberos, nfs-ganesha uses the hostname via getaddrinfo() and uses that when
		// connecting to the krb server. give all ganesha servers the same hostname so they can all
		// use the same krb credentials to auth
		Hostname:           fmt.Sprintf("%s-%s", nfs.Namespace, nfs.Name),
		SecurityContext:    &v1.PodSecurityContext{},
		ServiceAccountName: k8sutil.DefaultServiceAccount,
	}
	// Replace default unreachable node toleration
	k8sutil.AddUnreachableNodeToleration(&podSpec)

	if hostNetwork {
		podSpec.DNSPolicy = v1.DNSClusterFirstWithHostNet
	}
	nfs.Spec.Server.Placement.ApplyToPodSpec(&podSpec)

	if err := r.addSecurityConfigsToPod(nfs, &podSpec); err != nil {
		return nil, err
	}

	podTemplateSpec := v1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Name:   resourceName,
			Labels: getLabels(nfs, cfg.ID, true),
			Annotations: map[string]string{
				// set an annotation with the hash of the configmap data so that the pod will be
				// re-deployed if the config in the configmap changes. otherwise, the pod won't
				// restart when the config is updated.
				"config-hash": cfg.ConfigConfigMapHash,
			},
		},
		Spec: podSpec,
	}
	if nfs.Spec.Server.ClusterQoSPort != 0 {
		waitForDbusBeforeGanesha(&podTemplateSpec.Spec)
		podTemplateSpec.Spec.Containers = append(podTemplateSpec.Spec.Containers, r.clusterMembersContainer(nfs))
	}

	if hostNetwork {
		podSpec.DNSPolicy = v1.DNSClusterFirstWithHostNet
	} else if r.cephClusterSpec.Network.IsMultus() {
		if err := k8sutil.ApplyMultus(r.clusterInfo.Namespace, &r.cephClusterSpec.Network, &podTemplateSpec.ObjectMeta); err != nil {
			return nil, err
		}
	}

	nfs.Spec.Server.Annotations.ApplyToObjectMeta(&podTemplateSpec.ObjectMeta)
	nfs.Spec.Server.Labels.ApplyToObjectMeta(&podTemplateSpec.ObjectMeta)

	// Multiple replicas of the nfs service would be handled by creating a service and a new deployment for each one, rather than increasing the pod count here
	replicas := int32(1)
	deployment.Spec = apps.DeploymentSpec{
		RevisionHistoryLimit: controller.RevisionHistoryLimit(),
		Selector: &metav1.LabelSelector{
			MatchLabels: getLabels(nfs, cfg.ID, false),
		},
		Template: podTemplateSpec,
		Replicas: &replicas,
		// A server has one identity: one node ID in the recovery database and one CephFS
		// session. A second pod with the same identity takes the session away from the first,
		// which then fails every request it still receives. Stop the old pod before starting
		// the new one. This also makes the operator wait for the new pod before it updates the
		// next server, since no ready pod remains until then.
		Strategy: apps.DeploymentStrategy{
			Type: apps.RecreateDeploymentStrategyType,
		},
	}

	return deployment, nil
}

func (r *ReconcileCephNFS) connectionConfigInitContainer(nfs *cephv1.CephNFS, name string) v1.Container {
	_, cephConfigMount := cephConfigVolumeAndMount()

	// Use the cluster Ceph image to setup keyring even if the Ganesha image has been overridden.
	return controller.GenerateMinimalCephConfInitContainer(
		getNFSClientID(nfs, name),
		keyring.VolumeMount().KeyringFilePath(),
		r.cephClusterSpec.CephVersion.Image,
		r.cephClusterSpec.CephVersion.ImagePullPolicy,
		[]v1.VolumeMount{
			cephConfigMount,
			keyring.VolumeMount().Resource(instanceName(nfs, name)),
		},
		nfs.Spec.Server.Resources,
		controller.DefaultContainerSecurityContext(),
	)
}

func (r *ReconcileCephNFS) daemonContainer(nfs *cephv1.CephNFS, cfg daemonConfig) v1.Container {
	_, cephConfigMount := cephConfigVolumeAndMount()
	_, nfsConfigMount := nfsConfigVolumeAndMount(cfg.ConfigConfigMap)
	_, dbusMount := dbusVolumeAndMount()
	logLevel := "NIV_INFO" // Default log level
	if nfs.Spec.Server.LogLevel != "" {
		logLevel = nfs.Spec.Server.LogLevel
	}

	container := v1.Container{
		Name: ganeshaContainerName,
		Command: []string{
			"ganesha.nfsd",
		},
		Args: []string{
			"-F",           // foreground
			"-L", "STDERR", // log to stderr
			"-p", ganeshaPid, // PID file location
			"-N", logLevel, // Change Log level
		},
		Image:           r.GetNFSImage(nfs),
		ImagePullPolicy: r.GetNFSImagePullPolicy(nfs),
		VolumeMounts: []v1.VolumeMount{
			cephConfigMount,
			keyring.VolumeMount().Resource(instanceName(nfs, cfg.ID)),
			nfsConfigMount,
			dbusMount,
		},
		Env:             controller.DaemonEnvVars(r.cephClusterSpec),
		Resources:       nfs.Spec.Server.Resources,
		SecurityContext: controller.DefaultContainerSecurityContext(),
		LivenessProbe:   r.defaultGaneshaLivenessProbe(nfs),
	}
	return cephconfig.ConfigureLivenessProbe(container, nfs.Spec.Server.LivenessProbe)
}

func (r *ReconcileCephNFS) defaultGaneshaLivenessProbe(nfs *cephv1.CephNFS) *v1.Probe {
	failureThreshold := int32(10)
	nfsPort := nfs.GetPort()
	cephVersionWithRpcinfo := version.CephVersion{Major: 18, Minor: 2, Extra: 1}
	if r.clusterInfo.CephVersion.IsAtLeast(cephVersionWithRpcinfo) {
		// liveness-probe using rpcinfo utility
		//nolint:gosec // G115: port is CRD-validated to 1-65535
		return controller.GenerateLivenessProbeViaRpcinfo(uint16(nfsPort), failureThreshold)
	}
	// liveness-probe using K8s builtin TCP-socket action
	return controller.GenerateLivenessProbeTcpPort(nfsPort, failureThreshold)
}

func (r *ReconcileCephNFS) dbusContainer(nfs *cephv1.CephNFS) v1.Container {
	_, dbusMount := dbusVolumeAndMount()

	// uid of the "dbus" user in most (all?) Linux distributions
	dbusUID := int64(81)

	return v1.Container{
		Name: dbusContainerName,
		Command: []string{
			"dbus-daemon",
		},
		Args: []string{
			"--nofork",    // run in foreground
			"--system",    // use system config file (uses /run/dbus/system_bus_socket)
			"--nopidfile", // don't write a pid file
			// some dbus-daemon versions have a flag --nosyslog to send logs to stderr; not ceph upstream image
		},
		Image:           r.GetNFSImage(nfs),
		ImagePullPolicy: r.GetNFSImagePullPolicy(nfs),
		VolumeMounts: []v1.VolumeMount{
			dbusMount,
		},
		Env:       k8sutil.ClusterDaemonEnvVars(r.GetNFSImage(nfs)), // do not need access to Ceph env vars b/c not a Ceph daemon
		Resources: nfs.Spec.Server.Resources,
		SecurityContext: &v1.SecurityContext{
			RunAsUser: &dbusUID,
		},
	}
}

// waitForDbusBeforeGanesha puts the dbus sidecar first and holds the start of the other containers
// until it answers. NFS-Ganesha connects to D-Bus once, when it starts, and runs without it for
// good if that fails; the cluster members could then never be set and every server would give out
// the whole limit. The kubelet starts the containers in their order, each one after the
// postStart hook of the one before it has returned.
func waitForDbusBeforeGanesha(podSpec *v1.PodSpec) {
	dbus, others := []v1.Container{}, []v1.Container{}
	for _, c := range podSpec.Containers {
		if c.Name == dbusContainerName {
			c.Lifecycle = &v1.Lifecycle{PostStart: &v1.LifecycleHandler{
				Exec: &v1.ExecAction{Command: []string{"bash", "-c", waitForDbusScript}},
			}}
			dbus = append(dbus, c)
			continue
		}
		others = append(others, c)
	}
	podSpec.Containers = append(dbus, others...)
}

func (r *ReconcileCephNFS) GetNFSImage(nfs *cephv1.CephNFS) string {
	if nfs.Spec.Server.Image != "" {
		return nfs.Spec.Server.Image
	}

	return r.cephClusterSpec.CephVersion.Image
}

func (r *ReconcileCephNFS) GetNFSImagePullPolicy(nfs *cephv1.CephNFS) v1.PullPolicy {
	if nfs.Spec.Server.Image != "" {
		return controller.GetContainerImagePullPolicy(nfs.Spec.Server.ImagePullPolicy)
	}

	return controller.GetContainerImagePullPolicy(r.cephClusterSpec.CephVersion.ImagePullPolicy)
}

func getLabels(n *cephv1.CephNFS, name string, includeNewLabels bool) map[string]string {
	labels := controller.CephDaemonAppLabels(AppName, n.Namespace, "nfs", n.Name+"-"+name, n.Name, "cephnfses.ceph.rook.io", includeNewLabels)
	labels[CephNFSNameLabelKey] = n.Name
	labels["instance"] = name
	return labels
}

func cephConfigVolumeAndMount() (v1.Volume, v1.VolumeMount) {
	// nfs ganesha produces its own ceph config file, so cannot use controller.DaemonVolume or
	// controller.DaemonVolumeMounts since that will bring in global ceph config file
	cfgDir := cephclient.DefaultConfigDir
	volName := k8sutil.PathToVolumeName(cfgDir)
	v := v1.Volume{Name: volName, VolumeSource: v1.VolumeSource{EmptyDir: &v1.EmptyDirVolumeSource{}}}
	m := v1.VolumeMount{Name: volName, MountPath: cfgDir}
	return v, m
}

func nfsConfigVolumeAndMount(configConfigMap string) (v1.Volume, v1.VolumeMount) {
	cfgDir := "/etc/ganesha" // cfg file: /etc/ganesha/ganesha.conf
	cfgVolName := ganeshaConfigVolume
	configMapSource := &v1.ConfigMapVolumeSource{
		LocalObjectReference: v1.LocalObjectReference{Name: configConfigMap},
		Items:                []v1.KeyToPath{{Key: "config", Path: "ganesha.conf"}},
	}
	v := v1.Volume{Name: cfgVolName, VolumeSource: v1.VolumeSource{ConfigMap: configMapSource}}
	m := v1.VolumeMount{Name: cfgVolName, MountPath: cfgDir}
	return v, m
}

func dbusVolumeAndMount() (v1.Volume, v1.VolumeMount) {
	dbusSocketDir := "/run/dbus" // socket file: /run/dbus/system_bus_socket
	volName := k8sutil.PathToVolumeName(dbusSocketDir)
	v := v1.Volume{Name: volName, VolumeSource: v1.VolumeSource{EmptyDir: &v1.EmptyDirVolumeSource{}}}
	m := v1.VolumeMount{Name: volName, MountPath: dbusSocketDir}
	return v, m
}
