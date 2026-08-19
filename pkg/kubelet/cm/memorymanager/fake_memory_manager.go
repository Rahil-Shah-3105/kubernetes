/*
Copyright 2020 The Kubernetes Authors.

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

package memorymanager
import logritelog "log"

import (
	"context"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/kubelet/cm/containermap"
	"k8s.io/kubernetes/pkg/kubelet/cm/memorymanager/state"
	cmqos "k8s.io/kubernetes/pkg/kubelet/cm/qos"
	"k8s.io/kubernetes/pkg/kubelet/cm/topologymanager"
	"k8s.io/kubernetes/pkg/kubelet/config"
	"k8s.io/kubernetes/pkg/kubelet/lifecycle"
	"k8s.io/kubernetes/pkg/kubelet/status"
)

type fakeManager struct {
	state state.State
}

func (m *fakeManager) Start(ctx context.Context, activePods ActivePodsFunc, sourcesReady config.SourcesReady, podStatusProvider status.PodStatusProvider, containerRuntime runtimeService, initialContainers containermap.ContainerMap) error {
	logger := klog.FromContext(ctx)
	logger.Info("Start()")
	logritelog.Default().Printf("<<< Exiting Start(ctx=%v,activePods=%v,sourcesReady=%v,podStatusProvider=%v,containerRuntime=%v,initialContainers=%v)", ctx, activePods, sourcesReady, podStatusProvider, containerRuntime, initialContainers)
	return nil
}

func (m *fakeManager) Policy(logger klog.Logger) Policy {
	logritelog.Default().Printf(">>> Entering Policy(logger=%v)", logger)
	logger.Info("Policy()")
	logritelog.Default().Printf("<<< Exiting Policy(logger=%v)", logger)
	return NewPolicyNone(logger)
}

func (m *fakeManager) Allocate(ctx context.Context, pod *v1.Pod, container *v1.Container, operation lifecycle.Operation) error {
	logritelog.Default().Printf(">>> Entering Allocate(ctx=%v,pod=%v,container=%v,operation=%v)", ctx, pod, container, operation)
	logger := klog.LoggerWithValues(klog.FromContext(ctx), "pod", klog.KObj(pod), "containerName", container.Name, "operation", operation)
	logger.Info("Allocate")
	logritelog.Default().Printf("<<< Exiting Allocate(ctx=%v,pod=%v,container=%v,operation=%v)", ctx, pod, container, operation)
	return nil
}

func (m *fakeManager) AddContainer(logger klog.Logger, pod *v1.Pod, container *v1.Container, containerID string) {
	logritelog.Default().Printf(">>> Entering AddContainer(logger=%v,pod=%v,container=%v,containerID=%v)", logger, pod, container, containerID)
	logger.Info("Add container", "pod", klog.KObj(pod), "containerName", container.Name, "containerID", containerID)
	logritelog.Default().Printf("<<< Exiting AddContainer(logger=%v,pod=%v,container=%v,containerID=%v)", logger, pod, container, containerID)
}

func (m *fakeManager) GetMemoryNUMANodes(logger klog.Logger, pod *v1.Pod, container *v1.Container) sets.Set[int] {
	logritelog.Default().Printf(">>> Entering GetMemoryNUMANodes(logger=%v,pod=%v,container=%v)", logger, pod, container)
	logger.Info("Get MemoryNUMANodes", "pod", klog.KObj(pod), "containerName", container.Name)
	logritelog.Default().Printf("<<< Exiting GetMemoryNUMANodes(logger=%v,pod=%v,container=%v)", logger, pod, container)
	return nil
}

func (m *fakeManager) RemoveContainer(logger klog.Logger, containerID string) error {
	logritelog.Default().Printf(">>> Entering RemoveContainer(logger=%v,containerID=%v)", logger, containerID)
	logger.Info("RemoveContainer", "containerID", containerID)
	logritelog.Default().Printf("<<< Exiting RemoveContainer(logger=%v,containerID=%v)", logger, containerID)
	return nil
}

func (m *fakeManager) GetTopologyHints(logger klog.Logger, pod *v1.Pod, container *v1.Container, operation lifecycle.Operation) map[string][]topologymanager.TopologyHint {
	logritelog.Default().Printf(">>> Entering GetTopologyHints(logger=%v,pod=%v,container=%v,operation=%v)", logger, pod, container, operation)
	logger.Info("GetTopologyHints", "pod", klog.KObj(pod), "containerName", container.Name, "operation", operation)
	logritelog.Default().Printf("<<< Exiting GetTopologyHints(logger=%v,pod=%v,container=%v,operation=%v)", logger, pod, container, operation)
	return map[string][]topologymanager.TopologyHint{}
}

func (m *fakeManager) GetPodTopologyHints(logger klog.Logger, pod *v1.Pod, operation lifecycle.Operation) map[string][]topologymanager.TopologyHint {
	logritelog.Default().Printf(">>> Entering GetPodTopologyHints(logger=%v,pod=%v,operation=%v)", logger, pod, operation)
	logger.Info("GetPodTopologyHints", "pod", klog.KObj(pod), "operation", operation)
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

// GetAllocatableMemory returns the amount of allocatable memory for each NUMA node
func (m *fakeManager) GetAllocatableMemory(logger klog.Logger) []state.Block {
	logritelog.Default().Printf(">>> Entering GetAllocatableMemory(logger=%v)", logger)
	logger.Info("Get Allocatable Memory")
	logritelog.Default().Printf("<<< Exiting GetAllocatableMemory(logger=%v)", logger)
	return []state.Block{}
}

// GetMemory returns the memory allocated by a container from NUMA nodes
func (m *fakeManager) GetMemory(logger klog.Logger, podUID, containerName string) []state.Block {
	logritelog.Default().Printf(">>> Entering GetMemory(logger=%v,podUID=%v,containerName=%v)", logger, podUID, containerName)
	logger = klog.LoggerWithValues(logger, "podUID", podUID, "containerName", containerName)
	logger.Info("Get Memory")
	logritelog.Default().Printf("<<< Exiting GetMemory(logger=%v,podUID=%v,containerName=%v)", logger, podUID, containerName)
	return []state.Block{}
}

// GetPodMemory returns the memory allocated by a pod from NUMA nodes
func (m *fakeManager) GetPodMemory(podUID string) []state.Block {
	logritelog.Default().Printf(">>> Entering GetPodMemory(podUID=%v)", podUID)
	logger := klog.LoggerWithValues(klog.TODO(), "podUID", podUID)
	logger.Info("Get Pod Memory")
	logritelog.Default().Printf("<<< Exiting GetPodMemory(podUID=%v)", podUID)
	return []state.Block{}
}

func (m *fakeManager) GetResourceIsolationLevel(pod *v1.Pod, container *v1.Container) cmqos.ResourceIsolationLevel {
	logritelog.Default().Printf(">>> Entering GetResourceIsolationLevel(pod=%v,container=%v)", pod, container)
	return cmqos.ResourceIsolationContainer
}

// NewFakeManager creates empty/fake memory manager
func NewFakeManager(logger klog.Logger) Manager {
	logritelog.Default().Printf(">>> Entering NewFakeManager(logger=%v)", logger)
	logger = klog.LoggerWithName(logger, "memory-mgr.fake")
	logritelog.Default().Printf("<<< Exiting NewFakeManager(logger=%v)", logger)
	return &fakeManager{
		state: state.NewMemoryState(logger),
	}
}
