/*
Copyright 2026 The Rook Authors. All rights reserved.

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
	"testing"

	cephv1 "github.com/rook/rook/pkg/apis/ceph.rook.io/v1"
	"github.com/stretchr/testify/assert"
	"gopkg.in/ini.v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// A gateway group that already keeps its state in another pool must keep using
// it: the gateway config, the pod environment that registers and deregisters
// the gateway with the mon, and the default when the field is empty.
func TestGatewayPool(t *testing.T) {
	nvmeof := &cephv1.CephNVMeOFGateway{
		ObjectMeta: metav1.ObjectMeta{Name: "my-nvmeof", Namespace: "rook-ceph-test-ns"},
		Spec: cephv1.NVMeOFGatewaySpec{
			Image:     "quay.io/ceph/nvmeof:1.7",
			Group:     "group-a",
			Instances: 1,
		},
	}
	assert.Equal(t, nvmeofPoolName, gatewayPool(nvmeof))

	nvmeof.Spec.Pool = "my-state-pool"
	assert.Equal(t, "my-state-pool", gatewayPool(nvmeof))

	r, configHash := newDeploymentSpecTest(t)
	configMap, err := r.generateConfigMap(nvmeof, "a")
	assert.NoError(t, err)
	cfg, err := ini.Load([]byte(configMap.Data["config"]))
	assert.NoError(t, err)
	assert.Equal(t, "my-state-pool", cfg.Section("ceph").Key("pool").String())

	d, err := r.makeDeployment(nvmeof, "a", configMap.Name, configHash)
	assert.NoError(t, err)
	assertEnvVar(t, d.Spec.Template.Spec.InitContainers[0].Env, "POOL_NAME", "my-state-pool")
	assertEnvVar(t, d.Spec.Template.Spec.Containers[0].Env, "POOL_NAME", "my-state-pool")

	effective, err := r.effectiveGatewayConfig(nvmeof)
	assert.NoError(t, err)
	assert.Equal(t, "my-state-pool", effective.Section("ceph").Key("pool").String())
}
