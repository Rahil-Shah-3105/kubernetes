/*
Copyright 2017 The Kubernetes Authors.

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

package cpumanager
import logritelog "log"

import (
	"context"

	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/kubelet/cm/containermap"
	"k8s.io/kubernetes/pkg/kubelet/cm/cpumanager/state"
	cmqos "k8s.io/kubernetes/pkg/kubelet/cm/qos"
	"k8s.io/kubernetes/pkg/kubelet/cm/topologymanager"
	"k8s.io/kubernetes/pkg/kubelet/config"
	"k8s.io/kubernetes/pkg/kubelet/lifecycle"
	"k8s.io/kubernetes/pkg/kubelet/status"
	"k8s.io/utils/cpuset"
)

type fakeManager struct {
	logger klog.Logger
	state  state.State
}

func (m *fakeManager) Start(ctx context.Context, activePods ActivePodsFunc, sourcesReady config.SourcesReady, podStatusProvider status.PodStatusProvider, containerRuntime runtimeService, initialContainers containermap.ContainerMap) error {
	logger := klog.FromContext(ctx)
	logger.Info("Start()")
	logritelog.Default().Printf("<<< Exiting Start(ctx=%v,activePods=%v,sourcesReady=%v,podStatusProvider=%v,containerRuntime=%v,initialContainers=%v)", ctx, activePods, sourcesReady, podStatusProvider, containerRuntime, initialContainers)
	return nil
}

func (m *fakeManager) Policy() Policy {
	logritelog.Default().Printf(">>> Entering Policy()")
	m.logger.Info("Policy()")
	pol, _ := NewNonePolicy(nil)
	logritelog.Default().Printf("<<< Exiting Policy()")
	return pol
}

func (m *fakeManager) Allocate(ctx context.Context, pod *v1.Pod, container *v1.Container, operation lifecycle.Operation) error {
	logritelog.Default().Printf(">>> Entering Allocate(ctx=%v,pod=%v,container=%v,operation=%v)", ctx, pod, container, operation)
	logger := klog.FromContext(ctx)
	logger.Info("Allocate", "pod", klog.KObj(pod), "containerName", container.Name, "operation", operation)
	logritelog.Default().Printf("<<< Exiting Allocate(ctx=%v,pod=%v,container=%v,operation=%v)", ctx, pod, container, operation)
	return nil
}

func (m *fakeManager) AddContainer(logger klog.Logger, pod *v1.Pod, container *v1.Container, containerID string) {
	logritelog.Default().Printf(">>> Entering AddContainer(logger=%v,pod=%v,container=%v,containerID=%v)", logger, pod, container, containerID)
	logger.Info("AddContainer", "pod", klog.KObj(pod), "containerName", container.Name, "containerID", containerID)
	logritelog.Default().Printf("<<< Exiting AddContainer(logger=%v,pod=%v,container=%v,containerID=%v)", logger, pod, container, containerID)
}

func (m *fakeManager) RemoveContainer(logger klog.Logger, containerID string) error {
	logritelog.Default().Printf(">>> Entering RemoveContainer(logger=%v,containerID=%v)", logger, containerID)
	logger.Info("RemoveContainer", "containerID", containerID)
	logritelog.Default().Printf("<<< Exiting RemoveContainer(logger=%v,containerID=%v)", logger, containerID)
	return nil
}

func (m *fakeManager) GetTopologyHints(logger klog.Logger, pod *v1.Pod, container *v1.Container, operation lifecycle.Operation) map[string][]topologymanager.TopologyHint {
	logritelog.Default().Printf(">>> Entering GetTopologyHints(logger=%v,pod=%v,container=%v,operation=%v)", logger, pod, container, operation)
	logger.Info("Get container topology hints", "operation", operation)
	logritelog.Default().Printf("<<< Exiting GetTopologyHints(logger=%v,pod=%v,container=%v,operation=%v)", logger, pod, container, operation)
	return map[string][]topologymanager.TopologyHint{}
}

func (m *fakeManager) GetPodTopologyHints(logger klog.Logger, pod *v1.Pod, operation lifecycle.Operation) map[string][]topologymanager.TopologyHint {
	logritelog.Default().Printf(">>> Entering GetPodTopologyHints(logger=%v,pod=%v,operation=%v)", logger, pod, operation)
	logger.Info("Get pod topology hints", "operation", operation)
	logritelog.Default().Printf("<<< Exiting GetPodTopologyHints(logger=%v,pod=%v,operation=%v)", logger, pod, operation)
	return map[string][]topologymanager.TopologyHint{}
}

func (m *fakeManager) AllocatePod(logger klog.Logger, pod *v1.Pod, operation lifecycle.Operation) error {
	logritelog.Default().Printf(">>> Entering AllocatePod(logger=%v,pod=%v,operation=%v)", logger, pod, operation)
	logger.Info("AllocatePod", "pod", klog.KObj(pod), "operation", operation)
	logritelog.Default().Printf("<<< Exiting AllocatePod(logger=%v,pod=%v,operation=%v)", logger, pod, operation)
	return nil
}

func (m *fakeManager) State() state.Reader {
	logritelog.Default().Printf(">>> Entering State()")
	return m.state
}

func (m *fakeManager) GetExclusiveCPUs(podUID, containerName string) cpuset.CPUSet {
	logritelog.Default().Printf(">>> Entering GetExclusiveCPUs(podUID=%v,containerName=%v)", podUID, containerName)
	m.logger.Info("GetExclusiveCPUs", "podUID", podUID, "containerName", containerName)
	logritelog.Default().Printf("<<< Exiting GetExclusiveCPUs(podUID=%v,containerName=%v)", podUID, containerName)
	return cpuset.New()
}

func (m *fakeManager) GetPodCPUs(podUID string) cpuset.CPUSet {
	logritelog.Default().Printf(">>> Entering GetPodCPUs(podUID=%v)", podUID)
	m.logger.Info("GetPodCPUs", "podUID", podUID)
	logritelog.Default().Printf("<<< Exiting GetPodCPUs(podUID=%v)", podUID)
	return cpuset.New()
}

func (m *fakeManager) GetAllocatableCPUs() cpuset.CPUSet {
	logritelog.Default().Printf(">>> Entering GetAllocatableCPUs()")
	m.logger.Info("Get Allocatable CPUs")
	logritelog.Default().Printf("<<< Exiting GetAllocatableCPUs()")
	return cpuset.New()
}

func (m *fakeManager) GetCPUAffinity(podUID, containerName string) cpuset.CPUSet {
	logritelog.Default().Printf(">>> Entering GetCPUAffinity(podUID=%v,containerName=%v)", podUID, containerName)
	m.logger.Info("GetCPUAffinity", "podUID", podUID, "containerName", containerName)
	logritelog.Default().Printf("<<< Exiting GetCPUAffinity(podUID=%v,containerName=%v)", podUID, containerName)
	return cpuset.New()
}

func (m *fakeManager) GetAllCPUs() cpuset.CPUSet {
	logritelog.Default().Printf(">>> Entering GetAllCPUs()")
	m.logger.Info("GetAllCPUs")
	logritelog.Default().Printf("<<< Exiting GetAllCPUs()")
	return cpuset.New()
}

func (m *fakeManager) GetResourceIsolationLevel(pod *v1.Pod, container *v1.Container) cmqos.ResourceIsolationLevel {
	logritelog.Default().Printf(">>> Entering GetResourceIsolationLevel(pod=%v,container=%v)", pod, container)
	return cmqos.ResourceIsolationContainer
}

// NewFakeManager creates empty/fake cpu manager
func NewFakeManager(logger klog.Logger) Manager {
	logritelog.Default().Printf(">>> Entering NewFakeManager(logger=%v)", logger)
	logger = klog.LoggerWithName(logger, "cpu.fake")
	logritelog.Default().Printf("<<< Exiting NewFakeManager(logger=%v)", logger)
	return &fakeManager{
		logger: logger,
		state:  state.NewMemoryState(logger),
	}
}
