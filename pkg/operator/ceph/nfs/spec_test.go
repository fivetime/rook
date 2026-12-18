/*
Copyright 2019 The Rook Authors. All rights reserved.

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
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	cephv1 "github.com/rook/rook/pkg/apis/ceph.rook.io/v1"
	rookclient "github.com/rook/rook/pkg/client/clientset/versioned/fake"
	"github.com/rook/rook/pkg/client/clientset/versioned/scheme"
	"github.com/rook/rook/pkg/clusterd"
	cephclient "github.com/rook/rook/pkg/daemon/ceph/client"
	"github.com/rook/rook/pkg/operator/ceph/config"
	cephver "github.com/rook/rook/pkg/operator/ceph/version"
	"github.com/rook/rook/pkg/operator/k8sutil"
	optest "github.com/rook/rook/pkg/operator/test"
	exectest "github.com/rook/rook/pkg/util/exec/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apps "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func newDeploymentSpecTest(t *testing.T) (*ReconcileCephNFS, daemonConfig) {
	clientset := optest.New(t, 1)
	c := &clusterd.Context{
		Executor:      &exectest.MockExecutor{},
		RookClientset: rookclient.NewSimpleClientset(),
		Clientset:     clientset,
	}

	s := scheme.Scheme
	object := []runtime.Object{
		&cephv1.CephNFS{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: namespace,
			},
			TypeMeta: controllerTypeMeta,
			Spec: cephv1.NFSGaneshaSpec{
				RADOS: cephv1.GaneshaRADOSSpec{
					Pool:      "foo",
					Namespace: namespace,
				},
				Server: cephv1.GaneshaServerSpec{
					Active: 1,
				},
			},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithRuntimeObjects(object...).Build()

	r := &ReconcileCephNFS{
		client:  cl,
		scheme:  scheme.Scheme,
		context: c,
		clusterInfo: &cephclient.ClusterInfo{
			FSID:        "myfsid",
			CephVersion: cephver.Squid,
		},
		cephClusterSpec: &cephv1.ClusterSpec{
			CephVersion: cephv1.CephVersionSpec{
				Image: "quay.io/ceph/ceph:v19",
			},
		},
	}

	id := "i"
	configName := "rook-ceph-nfs-my-nfs-i"
	cfg := daemonConfig{
		ID:                  id,
		ConfigConfigMap:     configName,
		ConfigConfigMapHash: "dcb0d2f5f5e86ec4929d8243cd640b8154165f8ff9b89809964fc7993e9b0101",
		DataPathMap: &config.DataPathMap{
			HostDataDir:        "",                          // nfs daemon does not store data on host, ...
			ContainerDataDir:   cephclient.DefaultConfigDir, // does share data in containers using emptyDir, ...
			HostLogAndCrashDir: "",                          // and does not log to /var/log/ceph dir nor create crash dumps
		},
	}

	return r, cfg
}

func TestDeploymentSpec(t *testing.T) {
	t.Run("basic", func(t *testing.T) {
		nfs := &cephv1.CephNFS{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "my-nfs",
				Namespace: "rook-ceph-test-ns",
			},
			Spec: cephv1.NFSGaneshaSpec{
				RADOS: cephv1.GaneshaRADOSSpec{
					Pool:      "myfs-data0",
					Namespace: "nfs-test-ns",
				},
				Server: cephv1.GaneshaServerSpec{
					Active: 3,
					Resources: v1.ResourceRequirements{
						Limits: v1.ResourceList{
							v1.ResourceCPU:    *resource.NewQuantity(500.0, resource.BinarySI),
							v1.ResourceMemory: *resource.NewQuantity(1024.0, resource.BinarySI),
						},
						Requests: v1.ResourceList{
							v1.ResourceCPU:    *resource.NewQuantity(200.0, resource.BinarySI),
							v1.ResourceMemory: *resource.NewQuantity(512.0, resource.BinarySI),
						},
					},
					PriorityClassName: "my-priority-class",
				},
			},
		}

		r, cfg := newDeploymentSpecTest(t)

		d, err := r.makeDeployment(nfs, cfg)
		assert.NoError(t, err)
		assert.NotEmpty(t, d.Spec.Template.Annotations)
		assert.Equal(t, "dcb0d2f5f5e86ec4929d8243cd640b8154165f8ff9b89809964fc7993e9b0101", d.Spec.Template.Annotations["config-hash"])

		// Deployment should have Ceph labels
		optest.AssertLabelsContainRookRequirements(t, d.ObjectMeta.Labels, AppName)

		podTemplate := optest.NewPodTemplateSpecTester(t, &d.Spec.Template)
		podTemplate.RunFullSuite(
			AppName,
			optest.ResourceLimitExpectations{
				CPUResourceLimit:      "500",
				MemoryResourceLimit:   "1Ki",
				CPUResourceRequest:    "200",
				MemoryResourceRequest: "512",
			},
		)
		assert.Equal(t, "my-priority-class", d.Spec.Template.Spec.PriorityClassName)
		assert.Equal(t, k8sutil.DefaultServiceAccount, d.Spec.Template.Spec.ServiceAccountName)
	})

	t.Run("with sssd sidecar", func(t *testing.T) {
		nfs := &cephv1.CephNFS{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "my-nfs",
				Namespace: "rook-ceph-test-ns",
			},
			Spec: cephv1.NFSGaneshaSpec{
				Server: cephv1.GaneshaServerSpec{
					Active: 3,
					Resources: v1.ResourceRequirements{
						Limits: v1.ResourceList{
							v1.ResourceCPU:    *resource.NewQuantity(500.0, resource.BinarySI),
							v1.ResourceMemory: *resource.NewQuantity(1024.0, resource.BinarySI),
						},
						Requests: v1.ResourceList{
							v1.ResourceCPU:    *resource.NewQuantity(200.0, resource.BinarySI),
							v1.ResourceMemory: *resource.NewQuantity(512.0, resource.BinarySI),
						},
					},
				},
				Security: &cephv1.NFSSecuritySpec{
					SSSD: &cephv1.SSSDSpec{
						Sidecar: &cephv1.SSSDSidecar{
							Image:      "quay.io/sssd/sssd:latest",
							DebugLevel: 6,
							SSSDConfigFile: cephv1.SSSDSidecarConfigFile{
								VolumeSource: &cephv1.ConfigFileVolumeSource{
									ConfigMap: &v1.ConfigMapVolumeSource{},
								},
							},
							Resources: v1.ResourceRequirements{
								Limits: v1.ResourceList{
									v1.ResourceCPU:    *resource.NewQuantity(500.0, resource.BinarySI),
									v1.ResourceMemory: *resource.NewQuantity(1024.0, resource.BinarySI),
								},
								Requests: v1.ResourceList{
									v1.ResourceCPU:    *resource.NewQuantity(200.0, resource.BinarySI),
									v1.ResourceMemory: *resource.NewQuantity(512.0, resource.BinarySI),
								},
							},
						},
					},
				},
			},
		}

		r, cfg := newDeploymentSpecTest(t)

		d, err := r.makeDeployment(nfs, cfg)
		assert.NoError(t, err)
		assert.NotEmpty(t, d.Spec.Template.Annotations)
		assert.Equal(t, "dcb0d2f5f5e86ec4929d8243cd640b8154165f8ff9b89809964fc7993e9b0101", d.Spec.Template.Annotations["config-hash"])

		// Deployment should have Ceph labels
		optest.AssertLabelsContainRookRequirements(t, d.ObjectMeta.Labels, AppName)

		// this also ensures that the things added for the SSSD sidecar don't include duplicate
		// volumes/mounts and that all volumes/mounts have a corresponding mount/volume
		podTemplate := optest.NewPodTemplateSpecTester(t, &d.Spec.Template)
		podTemplate.RunFullSuite(
			AppName,
			optest.ResourceLimitExpectations{
				CPUResourceLimit:      "500",
				MemoryResourceLimit:   "1Ki",
				CPUResourceRequest:    "200",
				MemoryResourceRequest: "512",
			},
		)

		initNames := []string{}
		for _, init := range d.Spec.Template.Spec.InitContainers {
			initNames = append(initNames, init.Name)
		}
		assert.Contains(t, initNames, "generate-nsswitch-conf")
		assert.Contains(t, initNames, "copy-sssd-sockets")

		contNames := []string{}
		for _, cont := range d.Spec.Template.Spec.Containers {
			contNames = append(contNames, cont.Name)
		}
		assert.Contains(t, contNames, "sssd")
	})

	t.Run("with kerberos", func(t *testing.T) {
		nfs := &cephv1.CephNFS{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "my-nfs",
				Namespace: "rook-ceph-test-ns",
			},
			Spec: cephv1.NFSGaneshaSpec{
				Server: cephv1.GaneshaServerSpec{
					Active: 3,
					Resources: v1.ResourceRequirements{
						Limits: v1.ResourceList{
							v1.ResourceCPU:    *resource.NewQuantity(500.0, resource.BinarySI),
							v1.ResourceMemory: *resource.NewQuantity(1024.0, resource.BinarySI),
						},
						Requests: v1.ResourceList{
							v1.ResourceCPU:    *resource.NewQuantity(200.0, resource.BinarySI),
							v1.ResourceMemory: *resource.NewQuantity(512.0, resource.BinarySI),
						},
					},
				},
				Security: &cephv1.NFSSecuritySpec{
					Kerberos: &cephv1.KerberosSpec{
						ConfigFiles: cephv1.KerberosConfigFiles{
							VolumeSource: &cephv1.ConfigFileVolumeSource{
								ConfigMap: &v1.ConfigMapVolumeSource{},
							},
						},
						KeytabFile: cephv1.KerberosKeytabFile{
							VolumeSource: &cephv1.ConfigFileVolumeSource{
								Secret: &v1.SecretVolumeSource{},
							},
						},
					},
				},
			},
		}

		r, cfg := newDeploymentSpecTest(t)

		d, err := r.makeDeployment(nfs, cfg)
		assert.NoError(t, err)
		assert.NotEmpty(t, d.Spec.Template.Annotations)
		assert.Equal(t, "dcb0d2f5f5e86ec4929d8243cd640b8154165f8ff9b89809964fc7993e9b0101", d.Spec.Template.Annotations["config-hash"])

		// Deployment should have Ceph labels
		optest.AssertLabelsContainRookRequirements(t, d.ObjectMeta.Labels, AppName)

		// this also ensures that the things added for the Kerberos don't include duplicate
		// volumes/mounts and that all volumes/mounts have a corresponding mount/volume
		podTemplate := optest.NewPodTemplateSpecTester(t, &d.Spec.Template)
		podTemplate.RunFullSuite(
			AppName,
			optest.ResourceLimitExpectations{
				CPUResourceLimit:      "500",
				MemoryResourceLimit:   "1Ki",
				CPUResourceRequest:    "200",
				MemoryResourceRequest: "512",
			},
		)

		initNames := []string{}
		for _, init := range d.Spec.Template.Spec.InitContainers {
			initNames = append(initNames, init.Name)
		}
		assert.Contains(t, initNames, "generate-krb5-conf")

		contNames := []string{}
		for _, cont := range d.Spec.Template.Spec.Containers {
			contNames = append(contNames, cont.Name)
		}
		assert.NotContains(t, contNames, "sssd")
	})

	t.Run("with sssd sidecar and kerberos", func(t *testing.T) {
		nfs := &cephv1.CephNFS{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "my-nfs",
				Namespace: "rook-ceph-test-ns",
			},
			Spec: cephv1.NFSGaneshaSpec{
				RADOS: cephv1.GaneshaRADOSSpec{
					Pool:      "myfs-data0",
					Namespace: "nfs-test-ns",
				},
				Server: cephv1.GaneshaServerSpec{
					Active: 3,
					Resources: v1.ResourceRequirements{
						Limits: v1.ResourceList{
							v1.ResourceCPU:    *resource.NewQuantity(500.0, resource.BinarySI),
							v1.ResourceMemory: *resource.NewQuantity(1024.0, resource.BinarySI),
						},
						Requests: v1.ResourceList{
							v1.ResourceCPU:    *resource.NewQuantity(200.0, resource.BinarySI),
							v1.ResourceMemory: *resource.NewQuantity(512.0, resource.BinarySI),
						},
					},
				},
				Security: &cephv1.NFSSecuritySpec{
					Kerberos: &cephv1.KerberosSpec{
						ConfigFiles: cephv1.KerberosConfigFiles{
							VolumeSource: &cephv1.ConfigFileVolumeSource{
								ConfigMap: &v1.ConfigMapVolumeSource{},
							},
						},
						KeytabFile: cephv1.KerberosKeytabFile{
							VolumeSource: &cephv1.ConfigFileVolumeSource{
								Secret: &v1.SecretVolumeSource{},
							},
						},
					},
					SSSD: &cephv1.SSSDSpec{
						Sidecar: &cephv1.SSSDSidecar{
							Image:      "quay.io/sssd/sssd:latest",
							DebugLevel: 6,
							SSSDConfigFile: cephv1.SSSDSidecarConfigFile{
								VolumeSource: &cephv1.ConfigFileVolumeSource{
									ConfigMap: &v1.ConfigMapVolumeSource{},
								},
							},
							Resources: v1.ResourceRequirements{
								Limits: v1.ResourceList{
									v1.ResourceCPU:    *resource.NewQuantity(500.0, resource.BinarySI),
									v1.ResourceMemory: *resource.NewQuantity(1024.0, resource.BinarySI),
								},
								Requests: v1.ResourceList{
									v1.ResourceCPU:    *resource.NewQuantity(200.0, resource.BinarySI),
									v1.ResourceMemory: *resource.NewQuantity(512.0, resource.BinarySI),
								},
							},
						},
					},
				},
			},
		}

		r, cfg := newDeploymentSpecTest(t)

		d, err := r.makeDeployment(nfs, cfg)
		assert.NoError(t, err)
		assert.NotEmpty(t, d.Spec.Template.Annotations)
		assert.Equal(t, "dcb0d2f5f5e86ec4929d8243cd640b8154165f8ff9b89809964fc7993e9b0101", d.Spec.Template.Annotations["config-hash"])

		// Deployment should have Ceph labels
		optest.AssertLabelsContainRookRequirements(t, d.ObjectMeta.Labels, AppName)

		// this also ensures that the things added for the SSSD sidecar don't include duplicate
		// volumes/mounts and that all volumes/mounts have a corresponding mount/volume
		podTemplate := optest.NewPodTemplateSpecTester(t, &d.Spec.Template)
		podTemplate.RunFullSuite(
			AppName,
			optest.ResourceLimitExpectations{
				CPUResourceLimit:      "500",
				MemoryResourceLimit:   "1Ki",
				CPUResourceRequest:    "200",
				MemoryResourceRequest: "512",
			},
		)

		initNames := []string{}
		for _, init := range d.Spec.Template.Spec.InitContainers {
			initNames = append(initNames, init.Name)
		}
		assert.Contains(t, initNames, "generate-nsswitch-conf")
		assert.Contains(t, initNames, "copy-sssd-sockets")
		assert.Contains(t, initNames, "generate-krb5-conf")

		contNames := []string{}
		for _, cont := range d.Spec.Template.Spec.Containers {
			contNames = append(contNames, cont.Name)
		}
		assert.Contains(t, contNames, "sssd")
	})

	t.Run("basic with default liveness-probe", func(t *testing.T) {
		nfs := &cephv1.CephNFS{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "my-nfs",
				Namespace: "rook-ceph-test-ns",
			},
			Spec: cephv1.NFSGaneshaSpec{
				RADOS: cephv1.GaneshaRADOSSpec{
					Pool:      "myfs-data0",
					Namespace: "nfs-test-ns",
				},
				Server: cephv1.GaneshaServerSpec{
					Active: 3,
					Resources: v1.ResourceRequirements{
						Limits: v1.ResourceList{
							v1.ResourceCPU:    *resource.NewQuantity(500.0, resource.BinarySI),
							v1.ResourceMemory: *resource.NewQuantity(1024.0, resource.BinarySI),
						},
						Requests: v1.ResourceList{
							v1.ResourceCPU:    *resource.NewQuantity(200.0, resource.BinarySI),
							v1.ResourceMemory: *resource.NewQuantity(512.0, resource.BinarySI),
						},
					},
					PriorityClassName: "my-priority-class",
					LivenessProbe: &cephv1.ProbeSpec{
						Disabled: false,
					},
				},
			},
		}

		r, cfg := newDeploymentSpecTest(t)
		d, err := r.makeDeployment(nfs, cfg)
		assert.NoError(t, err)
		assert.NotEmpty(t, d.Spec.Template.Annotations)

		// Expects valid settings to default liveness-probe
		var ganeshaCont *v1.Container = nil
		for i := range d.Spec.Template.Spec.Containers {
			if d.Spec.Template.Spec.Containers[i].Name == "nfs-ganesha" {
				ganeshaCont = &d.Spec.Template.Spec.Containers[i]
				break
			}
		}
		assert.NotNil(t, ganeshaCont)
		assert.NotNil(t, ganeshaCont.LivenessProbe)
		assert.Equal(t, ganeshaCont.LivenessProbe.InitialDelaySeconds, int32(10))
		assert.Equal(t, ganeshaCont.LivenessProbe.FailureThreshold, int32(10))
		assert.GreaterOrEqual(t, ganeshaCont.LivenessProbe.TimeoutSeconds, int32(5))
	})

	t.Run("custom nfs port", func(t *testing.T) {
		customPort := int32(12049)
		nfs := &cephv1.CephNFS{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "my-nfs",
				Namespace: "rook-ceph-test-ns",
			},
			Spec: cephv1.NFSGaneshaSpec{
				Server: cephv1.GaneshaServerSpec{
					Active: 1,
					Port:   customPort,
				},
			},
		}

		r, cfg := newDeploymentSpecTest(t)
		d, err := r.makeDeployment(nfs, cfg)
		assert.NoError(t, err)

		var ganeshaCont *v1.Container
		for i := range d.Spec.Template.Spec.Containers {
			if d.Spec.Template.Spec.Containers[i].Name == "nfs-ganesha" {
				ganeshaCont = &d.Spec.Template.Spec.Containers[i]
				break
			}
		}
		assert.NotNil(t, ganeshaCont)
		assert.NotNil(t, ganeshaCont.LivenessProbe)
		assert.NotNil(t, ganeshaCont.LivenessProbe.Exec)
		// rpcinfo encodes the port in network byte order as 127.0.0.1.<hi>.<lo>
		assert.Contains(t, ganeshaCont.LivenessProbe.Exec.Command, "127.0.0.1.47.17")

		svc := r.generateCephNFSService(nfs, cfg)
		assert.Equal(t, customPort, svc.Spec.Ports[0].Port)
		assert.Equal(t, intstr.FromInt(int(customPort)), svc.Spec.Ports[0].TargetPort)
		assert.Empty(t, svc.Spec.ClusterIP)
	})

	t.Run("hostNetwork keeps headless service with custom port", func(t *testing.T) {
		hostNetwork := true
		customPort := int32(12049)
		nfs := &cephv1.CephNFS{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "my-nfs",
				Namespace: "rook-ceph-test-ns",
			},
			Spec: cephv1.NFSGaneshaSpec{
				Server: cephv1.GaneshaServerSpec{
					Active:      1,
					Port:        customPort,
					HostNetwork: &hostNetwork,
				},
			},
		}

		r, cfg := newDeploymentSpecTest(t)
		svc := r.generateCephNFSService(nfs, cfg)
		assert.Equal(t, v1.ClusterIPNone, svc.Spec.ClusterIP)
		assert.Equal(t, customPort, svc.Spec.Ports[0].Port)
		assert.Equal(t, intstr.FromInt(int(customPort)), svc.Spec.Ports[0].TargetPort)
	})
}

func TestCreateOrUpdateCephNFSServicePort(t *testing.T) {
	nfs := &cephv1.CephNFS{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-nfs",
			Namespace: "rook-ceph-test-ns",
		},
		TypeMeta: controllerTypeMeta,
		Spec: cephv1.NFSGaneshaSpec{
			Server: cephv1.GaneshaServerSpec{
				Active: 1,
			},
		},
	}

	r, cfg := newDeploymentSpecTest(t)

	err := r.createCephNFSService(nfs, cfg)
	assert.NoError(t, err)

	svc, err := r.context.Clientset.CoreV1().Services(nfs.Namespace).Get(t.Context(), instanceName(nfs, cfg.ID), metav1.GetOptions{})
	assert.NoError(t, err)
	assert.Equal(t, cephv1.DefaultNFSPort, svc.Spec.Ports[0].Port)

	expected := svc.DeepCopy()
	expected.Spec.Ports[0].Port = 12049
	expected.Spec.Ports[0].TargetPort = intstr.FromInt(12049)

	nfs.Spec.Server.Port = 12049
	err = r.createCephNFSService(nfs, cfg)
	assert.NoError(t, err)

	svc, err = r.context.Clientset.CoreV1().Services(nfs.Namespace).Get(t.Context(), instanceName(nfs, cfg.ID), metav1.GetOptions{})
	assert.NoError(t, err)
	assert.Equal(t, expected.Labels, svc.Labels)
	assert.Equal(t, expected.Spec, svc.Spec)
}

func TestGetGaneshaConfigNFSPort(t *testing.T) {
	nfs := &cephv1.CephNFS{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-nfs",
			Namespace: "rook-ceph",
		},
		Spec: cephv1.NFSGaneshaSpec{
			RADOS: cephv1.GaneshaRADOSSpec{
				Pool:      ".nfs",
				Namespace: "my-nfs",
			},
			Server: cephv1.GaneshaServerSpec{
				Active: 1,
			},
		},
	}

	cfg := getGaneshaConfig(nfs, cephver.Squid, "a")
	assert.Contains(t, cfg, "NFS_Port = 2049;")

	nfs.Spec.Server.Port = 12049
	cfg = getGaneshaConfig(nfs, cephver.Squid, "a")
	assert.Contains(t, cfg, "NFS_Port = 12049;")
}

func TestDeploymentConfigOverrides(t *testing.T) {
	r, cfg := newDeploymentSpecTest(t)
	nfs := baseCephNFS("my-nfs", "rook-ceph-test-ns")
	d, err := r.makeDeployment(nfs, cfg)
	require.NoError(t, err)

	var overrideVolume *v1.Volume
	for i := range d.Spec.Template.Spec.Volumes {
		volume := &d.Spec.Template.Spec.Volumes[i]
		if volume.Name == k8sutil.ConfigOverrideName {
			overrideVolume = volume
		}
	}
	require.NotNil(t, overrideVolume)
	require.NotNil(t, overrideVolume.Projected)
	require.Len(t, overrideVolume.Projected.Sources, 1)
	projection := overrideVolume.Projected.Sources[0].ConfigMap
	require.NotNil(t, projection)
	require.NotNil(t, projection.Optional)
	assert.True(t, *projection.Optional)
	assert.Equal(t, k8sutil.ConfigOverrideName, projection.Name)
	require.Len(t, projection.Items, 1)
	assert.Equal(t, k8sutil.ConfigOverrideVal, projection.Items[0].Key)
	assert.Equal(t, "ceph.conf", projection.Items[0].Path)

	init := d.Spec.Template.Spec.InitContainers[0]
	assert.Equal(t, "generate-minimal-ceph-conf", init.Name)
	var overrideMount *v1.VolumeMount
	for i := range init.VolumeMounts {
		mount := &init.VolumeMounts[i]
		if mount.Name == overrideVolume.Name {
			overrideMount = mount
		}
	}
	require.NotNil(t, overrideMount)
	assert.True(t, overrideMount.ReadOnly)
	assert.NotEqual(t, cephclient.DefaultConfigDir, overrideMount.MountPath)
	optest.NewPodSpecTester(t, &d.Spec.Template.Spec).AssertVolumesAndMountsMatch()
}

// A Ganesha server keeps one identity in the recovery database and one CephFS
// session, so the old pod must be gone before the new one starts.
func TestDeploymentStopsOldPodFirst(t *testing.T) {
	r, cfg := newDeploymentSpecTest(t)
	nfs := baseCephNFS("my-nfs", "rook-ceph-test-ns")

	d, err := r.makeDeployment(nfs, cfg)
	require.NoError(t, err)
	assert.Equal(t, apps.RecreateDeploymentStrategyType, d.Spec.Strategy.Type)
	assert.Nil(t, d.Spec.Strategy.RollingUpdate)
}

// The cluster members sidecar must stop when it is asked to: the pod is gone only when its last
// container is, and the next pod of the server waits for that. The script runs here as it does
// in a container, as the first process of a PID namespace, which gets only the signals it handles.
func TestClusterMembersScriptStopsOnSignal(t *testing.T) {
	ns := []string{"--pid", "--fork", "--kill-child"}
	if os.Geteuid() != 0 {
		ns = append([]string{"--user", "--map-root-user"}, ns...)
	}
	if err := exec.Command("unshare", append(ns, "bash", "-c", "true")...).Run(); err != nil {
		t.Skipf("cannot start bash in a new PID namespace: %v", err)
	}
	bin := t.TempDir()
	for _, name := range []string{"getent", "dbus-send"} {
		require.NoError(t, os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\nexit 0\n"), 0o700)) //nolint:gosec // stubs that the test runs
	}
	cmd := exec.Command("unshare", append(ns, "bash", "-c", clusterMembersScript)...) //nolint:gosec // fixed arguments
	cmd.Env = []string{"PATH=" + bin + ":" + os.Getenv("PATH"), "POD_IP=192.0.2.1", "MEMBERS_DNS=members.invalid"}
	require.NoError(t, cmd.Start())
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	defer func() { _ = cmd.Process.Kill() }()

	// unshare stays in the old namespace; its only child is the shell.
	time.Sleep(time.Second)
	children, err := os.ReadFile(fmt.Sprintf("/proc/%d/task/%d/children", cmd.Process.Pid, cmd.Process.Pid))
	require.NoError(t, err)
	shell, err := strconv.Atoi(strings.TrimSpace(string(children)))
	require.NoError(t, err, "children of unshare: %q", children)
	require.NoError(t, syscall.Kill(shell, syscall.SIGTERM))
	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("the script was still running three seconds after SIGTERM")
	}
}

func TestGetGaneshaConfigCopyOffload(t *testing.T) {
	nfs := &cephv1.CephNFS{
		ObjectMeta: metav1.ObjectMeta{Name: "my-nfs", Namespace: "rook-ceph"},
		Spec: cephv1.NFSGaneshaSpec{
			RADOS:  cephv1.GaneshaRADOSSpec{Pool: ".nfs", Namespace: "my-nfs"},
			Server: cephv1.GaneshaServerSpec{Active: 1},
		},
	}

	cfg := getGaneshaConfig(nfs, cephver.Squid, "a")
	assert.NotContains(t, cfg, "Copy_Offload")
	assert.Contains(t, cfg, "Minor_Versions = 1, 2;\n}")

	off := false
	nfs.Spec.Server.CopyOffload = &off
	cfg = getGaneshaConfig(nfs, cephver.Squid, "a")
	assert.Contains(t, cfg, "Minor_Versions = 1, 2;\n\tCopy_Offload = false;\n}")

	on := true
	nfs.Spec.Server.CopyOffload = &on
	cfg = getGaneshaConfig(nfs, cephver.Squid, "a")
	assert.Contains(t, cfg, "Minor_Versions = 1, 2;\n\tCopy_Offload = true;\n}")
}

func TestGetGaneshaConfigPerServerRecovery(t *testing.T) {
	nfs := &cephv1.CephNFS{
		ObjectMeta: metav1.ObjectMeta{Name: "my-nfs", Namespace: "rook-ceph"},
		Spec: cephv1.NFSGaneshaSpec{
			RADOS:  cephv1.GaneshaRADOSSpec{Pool: ".nfs", Namespace: "my-nfs"},
			Server: cephv1.GaneshaServerSpec{Active: 2},
		},
	}

	cfg := getGaneshaConfig(nfs, cephver.Squid, "a")
	assert.Contains(t, cfg, `RecoveryBackend = "rados_cluster";`)
	assert.NotContains(t, cfg, "Server_Scope")
	assert.NotContains(t, cfg, "Server_Owner")
	assert.NotContains(t, cfg, "Cqos_Port")
	assert.NotContains(t, cfg, "Cluster_Members")

	nfs.Spec.Server.PerServerRecovery = true
	a := getGaneshaConfig(nfs, cephver.Squid, "a")
	assert.Contains(t, a, `RecoveryBackend = "rados_ng";`)
	assert.Contains(t, a, "Minor_Versions = 1, 2;\n\tServer_Scope = \"my-nfs.a\";\n\tServer_Owner = \"my-nfs.a\";\n}")
	// each server is a server of its own to the clients
	b := getGaneshaConfig(nfs, cephver.Squid, "b")
	assert.Contains(t, b, "Server_Scope = \"my-nfs.b\";\n\tServer_Owner = \"my-nfs.b\";")
	assert.NotContains(t, b, "my-nfs.a")

	// with the other line of the same block
	off := false
	nfs.Spec.Server.CopyOffload = &off
	a = getGaneshaConfig(nfs, cephver.Squid, "a")
	assert.Contains(t, a, "Minor_Versions = 1, 2;\n\tCopy_Offload = false;\n\tServer_Scope = \"my-nfs.a\";")
}

func TestClusterQoS(t *testing.T) {
	nfs := &cephv1.CephNFS{
		ObjectMeta: metav1.ObjectMeta{Name: "my-nfs", Namespace: "rook-ceph-test-ns"},
		Spec: cephv1.NFSGaneshaSpec{
			RADOS:  cephv1.GaneshaRADOSSpec{Pool: ".nfs", Namespace: "my-nfs"},
			Server: cephv1.GaneshaServerSpec{Active: 2},
		},
	}
	r, cfg := newDeploymentSpecTest(t)
	r.opManagerContext = context.TODO()
	services := r.context.Clientset.CoreV1().Services(nfs.Namespace)

	// off: no lines in the config, no sidecar, no service
	assert.NotContains(t, getGaneshaConfig(nfs, cephver.Squid, "a"), "Cqos_Port")
	d, err := r.makeDeployment(nfs, cfg)
	require.NoError(t, err)
	require.Len(t, d.Spec.Template.Spec.Containers, 2)
	// the pods of a CephNFS without it stay as they are
	assert.Equal(t, "nfs-ganesha", d.Spec.Template.Spec.Containers[0].Name)
	assert.Nil(t, d.Spec.Template.Spec.Containers[1].Lifecycle)
	require.NoError(t, r.reconcileClusterMembersService(nfs))
	_, err = services.Get(context.TODO(), "rook-ceph-nfs-my-nfs-members", metav1.GetOptions{})
	assert.True(t, kerrors.IsNotFound(err))

	nfs.Spec.Server.ClusterQoSPort = 18189
	assert.Contains(t, getGaneshaConfig(nfs, cephver.Squid, "a"),
		"NFS_Port = 2049;\n\tCqos_Port = 18189;\n\tCluster_Members = 127.0.0.1;\n}")

	d, err = r.makeDeployment(nfs, cfg)
	require.NoError(t, err)
	require.Len(t, d.Spec.Template.Spec.Containers, 3)
	// Ganesha connects to D-Bus only once: the bus has to answer before Ganesha is started
	dbus := d.Spec.Template.Spec.Containers[0]
	assert.Equal(t, "dbus-daemon", dbus.Name)
	require.NotNil(t, dbus.Lifecycle)
	assert.Contains(t, dbus.Lifecycle.PostStart.Exec.Command[2], "org.freedesktop.DBus.GetId")
	assert.Equal(t, "nfs-ganesha", d.Spec.Template.Spec.Containers[1].Name)
	sidecar := d.Spec.Template.Spec.Containers[2]
	assert.Equal(t, "cluster-members", sidecar.Name)
	assert.Equal(t, "quay.io/ceph/ceph:v19", sidecar.Image)
	assert.Contains(t, sidecar.Command[2], "SetClusterMembers")
	env := map[string]v1.EnvVar{}
	for _, e := range sidecar.Env {
		env[e.Name] = e
	}
	assert.Equal(t, "rook-ceph-nfs-my-nfs-members.rook-ceph-test-ns.svc", env["MEMBERS_DNS"].Value)
	assert.Equal(t, "status.podIP", env["POD_IP"].ValueFrom.FieldRef.FieldPath)
	// it talks to Ganesha over the bus of the pod
	require.Len(t, sidecar.VolumeMounts, 1)
	assert.Equal(t, "/run/dbus", sidecar.VolumeMounts[0].MountPath)
	optest.NewPodSpecTester(t, &d.Spec.Template.Spec).AssertVolumesAndMountsMatch()

	require.NoError(t, r.reconcileClusterMembersService(nfs))
	svc, err := services.Get(context.TODO(), "rook-ceph-nfs-my-nfs-members", metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, v1.ClusterIPNone, svc.Spec.ClusterIP)
	assert.True(t, svc.Spec.PublishNotReadyAddresses)
	assert.Equal(t, int32(18189), svc.Spec.Ports[0].Port)
	// the pods of all servers of this CephNFS, and of no other
	assert.Equal(t, map[string]string{"app": "rook-ceph-nfs", "ceph_nfs": "my-nfs"}, svc.Spec.Selector)
	for k, v := range svc.Spec.Selector {
		assert.Equal(t, v, d.Spec.Template.Labels[k])
	}

	// and off again
	nfs.Spec.Server.ClusterQoSPort = 0
	require.NoError(t, r.reconcileClusterMembersService(nfs))
	_, err = services.Get(context.TODO(), "rook-ceph-nfs-my-nfs-members", metav1.GetOptions{})
	assert.True(t, kerrors.IsNotFound(err))
}
