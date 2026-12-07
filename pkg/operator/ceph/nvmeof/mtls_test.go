/*
Copyright 2025 The Rook Authors. All rights reserved.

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

package nvmeof

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestMTLSEnabled(t *testing.T) {
	nvmeof := testGateway()
	assert.False(t, mtlsEnabled(nvmeof))
	for v, want := range map[string]bool{
		"True": true, "true": true, " yes ": true, "on": true, "1": true,
		"False": false, "no": false, "0": false, "": false, "enabled": false,
	} {
		nvmeof.Spec.NVMeOFConfig = map[string]map[string]string{"gateway": {"enable_auth": v}}
		assert.Equal(t, want, mtlsEnabled(nvmeof), "enable_auth=%q", v)
	}
}

func TestGatewayConfigPointsAtMTLSDir(t *testing.T) {
	conf, err := getNVMeOFGatewayConfig(nvmeofPoolName, "gw", "10.0.0.1", "group-a", false, true, nil)
	require.NoError(t, err)
	for _, f := range mtlsFiles {
		assert.Contains(t, conf, mtlsDir+"/"+f)
	}
	assert.NotContains(t, conf, "./server.key")

	// The user still decides whether auth is on.
	conf, err = getNVMeOFGatewayConfig(nvmeofPoolName, "gw", "10.0.0.1", "group-a", false, true,
		map[string]map[string]string{"gateway": {"enable_auth": "True"}})
	require.NoError(t, err)
	assert.Contains(t, conf, "enable_auth                      = True")
}

func findMTLSVolume(spec v1.PodSpec) (*v1.Volume, *v1.VolumeMount) {
	var vol *v1.Volume
	var mount *v1.VolumeMount
	for i := range spec.Volumes {
		if spec.Volumes[i].Name == mtlsVolName {
			vol = &spec.Volumes[i]
		}
	}
	for i := range spec.InitContainers[0].VolumeMounts {
		if spec.InitContainers[0].VolumeMounts[i].Name == mtlsVolName {
			mount = &spec.InitContainers[0].VolumeMounts[i]
		}
	}
	return vol, mount
}

func TestDeploymentMountsMTLSOnlyWhenEnabled(t *testing.T) {
	r, configHash := newDeploymentSpecTest(t)
	nvmeof := testGateway()

	d, err := r.makeDeployment(nvmeof, "0", "rook-ceph-nvmeof-my-nvmeof-config", configHash)
	require.NoError(t, err)
	vol, mount := findMTLSVolume(d.Spec.Template.Spec)
	assert.Nil(t, vol)
	assert.Nil(t, mount)

	nvmeof.Spec.NVMeOFConfig = map[string]map[string]string{"gateway": {"enable_auth": "True"}}
	d, err = r.makeDeployment(nvmeof, "0", "rook-ceph-nvmeof-my-nvmeof-config", configHash)
	require.NoError(t, err)
	spec := d.Spec.Template.Spec
	vol, mount = findMTLSVolume(spec)
	require.NotNil(t, vol)
	require.NotNil(t, vol.Secret)
	assert.Equal(t, "rook-ceph-nvmeof-my-nvmeof-mtls", vol.Secret.SecretName)
	require.Len(t, vol.Secret.Items, len(mtlsFiles))
	for _, it := range vol.Secret.Items {
		assert.Equal(t, int32(0o400), *it.Mode)
	}
	require.NotNil(t, mount)
	assert.Equal(t, mtlsMountDir, mount.MountPath)
	assert.True(t, mount.ReadOnly)
	// The daemon reads the copies, not the Secret.
	for _, m := range spec.Containers[0].VolumeMounts {
		assert.NotEqual(t, mtlsVolName, m.Name)
	}
	// The other mounts are still there.
	names := map[string]bool{}
	for _, m := range spec.InitContainers[0].VolumeMounts {
		names[m.Name] = true
	}
	assert.True(t, names[encryptionKeyVolName])

	for _, f := range mtlsFiles {
		assert.Contains(t, connectionConfigScript, f)
	}
	assert.Contains(t, connectionConfigScript, "/tmp/nvmeof-mtls")
	assert.Contains(t, connectionConfigScript, mtlsDir)
}

func TestCheckMTLSSecret(t *testing.T) {
	r, _ := newDeploymentSpecTest(t)
	r.opManagerContext = context.TODO()
	nvmeof := testGateway()
	secrets := r.context.Clientset.CoreV1().Secrets(nvmeof.Namespace)

	// Off: nothing is required.
	require.NoError(t, r.checkMTLSSecret(nvmeof))

	nvmeof.Spec.NVMeOFConfig = map[string]map[string]string{"gateway": {"enable_auth": "True"}}
	err := r.checkMTLSSecret(nvmeof)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "rook-ceph-nvmeof-my-nvmeof-mtls")

	s := &v1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "rook-ceph-nvmeof-my-nvmeof-mtls", Namespace: nvmeof.Namespace},
		Data: map[string][]byte{
			"server.key": []byte("k"), "server.crt": []byte("c"), "client.key": []byte("k"),
		},
	}
	_, err = secrets.Create(context.TODO(), s, metav1.CreateOptions{})
	require.NoError(t, err)
	err = r.checkMTLSSecret(nvmeof)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "client.crt")

	s.Data["client.crt"] = []byte("c")
	_, err = secrets.Update(context.TODO(), s, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.NoError(t, r.checkMTLSSecret(nvmeof))
}
