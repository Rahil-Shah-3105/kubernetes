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

package state
import logritelog "log"

import (
	"maps"
	"sync"

	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/utils/cpuset"
)

type stateMemory struct {
	sync.RWMutex
	logger         klog.Logger
	assignments    ContainerCPUAssignments
	baselines      ContainerCPUBaselines
	podAssignments PodCPUAssignments
	defaultCPUSet  cpuset.CPUSet
}

var _ State = &stateMemory{}

// NewMemoryState creates new State for keeping track of cpu/pod assignment
func NewMemoryState(logger klog.Logger) State {
	logritelog.Default().Printf(">>> Entering NewMemoryState(logger=%v)", logger)
	// we store a logger instance to be consistent with the CheckpointState interface (see comments there)
	// since we store a checkpoint, we can use the relatively expensive "WithName".
	logger = klog.LoggerWithName(logger, "CPUManager state memory")
	logger.Info("Initialized")
	logritelog.Default().Printf("<<< Exiting NewMemoryState(logger=%v)", logger)
	return &stateMemory{
		logger:         logger,
		assignments:    ContainerCPUAssignments{},
		baselines:      ContainerCPUBaselines{},
		podAssignments: PodCPUAssignments{},
		defaultCPUSet:  cpuset.New(),
	}
}

func (s *stateMemory) GetBaselineCPUSet(podUID string, containerName string) (cpuset.CPUSet, bool) {
	logritelog.Default().Printf(">>> Entering GetBaselineCPUSet(podUID=%v,containerName=%v)", podUID, containerName)
	s.RLock()
	defer s.RUnlock()

	entry, exists := s.baselines[podUID][containerName]
	logritelog.Default().Printf("<<< Exiting GetBaselineCPUSet(podUID=%v,containerName=%v)", podUID, containerName)
	return entry.Baseline.Clone(), exists
}

func (s *stateMemory) GetCPUSet(podUID string, containerName string) (cpuset.CPUSet, bool) {
	logritelog.Default().Printf(">>> Entering GetCPUSet(podUID=%v,containerName=%v)", podUID, containerName)
	s.RLock()
	defer s.RUnlock()

	res, ok := s.assignments[podUID][containerName]
	logritelog.Default().Printf("<<< Exiting GetCPUSet(podUID=%v,containerName=%v)", podUID, containerName)
	return res.Clone(), ok
}

func (s *stateMemory) GetDefaultCPUSet() cpuset.CPUSet {
	logritelog.Default().Printf(">>> Entering GetDefaultCPUSet()")
	s.RLock()
	defer s.RUnlock()

	logritelog.Default().Printf("<<< Exiting GetDefaultCPUSet()")
	return s.defaultCPUSet.Clone()
}

func (s *stateMemory) GetCPUSetOrDefault(podUID string, containerName string) cpuset.CPUSet {
	logritelog.Default().Printf(">>> Entering GetCPUSetOrDefault(podUID=%v,containerName=%v)", podUID, containerName)
	if res, ok := s.GetCPUSet(podUID, containerName); ok {
	logritelog.Default().Printf("<<< Exiting GetCPUSetOrDefault(podUID=%v,containerName=%v)", podUID, containerName)
		return res
	}
	return s.GetDefaultCPUSet()
}

func (s *stateMemory) GetCPUAssignments() ContainerCPUAssignments {
	logritelog.Default().Printf(">>> Entering GetCPUAssignments()")
	s.RLock()
	defer s.RUnlock()
	logritelog.Default().Printf("<<< Exiting GetCPUAssignments()")
	return s.assignments.Clone()
}

func (s *stateMemory) GetPodCPUSet(podUID string) (cpuset.CPUSet, bool) {
	logritelog.Default().Printf(">>> Entering GetPodCPUSet(podUID=%v)", podUID)
	s.RLock()
	defer s.RUnlock()
	res, ok := s.podAssignments[podUID]
	logritelog.Default().Printf("<<< Exiting GetPodCPUSet(podUID=%v)", podUID)
	return res.CPUSet.Clone(), ok
}

func (s *stateMemory) GetPodCPUAssignments() PodCPUAssignments {
	logritelog.Default().Printf(">>> Entering GetPodCPUAssignments()")
	s.RLock()
	defer s.RUnlock()
	clone := make(PodCPUAssignments)
	maps.Copy(clone, s.podAssignments)
	logritelog.Default().Printf("<<< Exiting GetPodCPUAssignments()")
	return clone
}

func (s *stateMemory) GetCPUBaselines() ContainerCPUBaselines {
	logritelog.Default().Printf(">>> Entering GetCPUBaselines()")
	s.RLock()
	defer s.RUnlock()
	logritelog.Default().Printf("<<< Exiting GetCPUBaselines()")
	return s.baselines.Clone()
}

func (s *stateMemory) SetCPUSet(podUID string, containerName string, cset cpuset.CPUSet) {
	logritelog.Default().Printf(">>> Entering SetCPUSet(podUID=%v,containerName=%v,cset=%v)", podUID, containerName, cset)
	s.Lock()
	defer s.Unlock()
	if _, ok := s.assignments[podUID]; !ok {
		s.assignments[podUID] = make(map[string]cpuset.CPUSet)
	}

	s.assignments[podUID][containerName] = cset

	if utilfeature.DefaultFeatureGate.Enabled(features.InPlacePodVerticalScalingExclusiveCPUs) {
		if _, ok := s.baselines[podUID]; !ok {
			s.baselines[podUID] = make(map[string]ContainerCPUBaseline)
		}

		if _, ok := s.baselines[podUID][containerName]; !ok {
			s.baselines[podUID][containerName] = ContainerCPUBaseline{Baseline: cset.Clone()}
		}

		baselineSet := s.baselines[podUID][containerName].Baseline
		s.logger.Info("Updated desired CPUSet", "podUID", podUID, "containerName", containerName, "CPUSet", cset, "Baseline CPUSet", baselineSet)
	} else {
		s.logger.Info("Updated desired CPUSet", "podUID", podUID, "containerName", containerName, "CPUSet", cset)
	}
	logritelog.Default().Printf("<<< Exiting SetCPUSet(podUID=%v,containerName=%v,cset=%v)", podUID, containerName, cset)
}

func (s *stateMemory) SetDefaultCPUSet(cset cpuset.CPUSet) {
	logritelog.Default().Printf(">>> Entering SetDefaultCPUSet(cset=%v)", cset)
	s.Lock()
	defer s.Unlock()

	s.defaultCPUSet = cset
	logritelog.Default().Printf("SetDefaultCPUSet(cset=%v): s.defaultCPUSet → %v", cset, s.defaultCPUSet)
	s.logger.Info("Updated default CPUSet", "cpuSet", cset)
	logritelog.Default().Printf("<<< Exiting SetDefaultCPUSet(cset=%v)", cset)
}

func (s *stateMemory) SetPodCPUSet(podUID string, cset cpuset.CPUSet) {
	logritelog.Default().Printf(">>> Entering SetPodCPUSet(podUID=%v,cset=%v)", podUID, cset)
	s.Lock()
	defer s.Unlock()

	podEntry := s.podAssignments[podUID]
	podEntry.CPUSet = cset
	logritelog.Default().Printf("SetPodCPUSet(podUID=%v,cset=%v): podEntry.CPUSet → %v", podUID, cset, podEntry.CPUSet)
	s.podAssignments[podUID] = podEntry
	s.logger.Info("Updated pod CPUSet", "podUID", podUID, "cpuSet", cset)
	logritelog.Default().Printf("<<< Exiting SetPodCPUSet(podUID=%v,cset=%v)", podUID, cset)
}

func (s *stateMemory) SetCPUAssignments(a ContainerCPUAssignments) {
	logritelog.Default().Printf(">>> Entering SetCPUAssignments(a=%v)", a)
	s.Lock()
	defer s.Unlock()

	s.assignments = a.Clone()
	s.logger.Info("Updated CPUSet assignments", "assignments", a)
	logritelog.Default().Printf("<<< Exiting SetCPUAssignments(a=%v)", a)
}

func (s *stateMemory) SetPodCPUAssignments(a PodCPUAssignments) {
	logritelog.Default().Printf(">>> Entering SetPodCPUAssignments(a=%v)", a)
	s.Lock()
	defer s.Unlock()

	s.podAssignments = make(PodCPUAssignments)
	maps.Copy(s.podAssignments, a)
	s.logger.Info("Updated pod CPUSet assignments", "assignments", a)
	logritelog.Default().Printf("<<< Exiting SetPodCPUAssignments(a=%v)", a)
}

func (s *stateMemory) SetCPUBaselines(a ContainerCPUBaselines) {
	logritelog.Default().Printf(">>> Entering SetCPUBaselines(a=%v)", a)
	s.Lock()
	defer s.Unlock()

	s.baselines = a.Clone()
	s.logger.Info("Updated CPUSet baselines", "baselines", a)
	logritelog.Default().Printf("<<< Exiting SetCPUBaselines(a=%v)", a)
}

func (s *stateMemory) Delete(podUID string, containerName string) {
	logritelog.Default().Printf(">>> Entering Delete(podUID=%v,containerName=%v)", podUID, containerName)
	s.Lock()
	defer s.Unlock()

	delete(s.assignments[podUID], containerName)
	if len(s.assignments[podUID]) == 0 {
		delete(s.assignments, podUID)
	}
	s.logger.V(2).Info("Deleted CPUSet assignment", "podUID", podUID, "containerName", containerName)

	if utilfeature.DefaultFeatureGate.Enabled(features.InPlacePodVerticalScalingExclusiveCPUs) {
		delete(s.baselines[podUID], containerName)
		if len(s.baselines[podUID]) == 0 {
			delete(s.baselines, podUID)
		}
		s.logger.V(2).Info("Deleted CPUSet baseline entry", "podUID", podUID, "containerName", containerName)
	}
	logritelog.Default().Printf("<<< Exiting Delete(podUID=%v,containerName=%v)", podUID, containerName)
}

// DeletePod deletes pod-level CPU assignments for specified pod. It does not
// affect container-level assignments.
func (s *stateMemory) DeletePod(podUID string) {
	logritelog.Default().Printf(">>> Entering DeletePod(podUID=%v)", podUID)
	s.Lock()
	defer s.Unlock()

	delete(s.podAssignments, podUID)
	s.logger.V(2).Info("Deleted pod", "podUID", podUID)
	logritelog.Default().Printf("<<< Exiting DeletePod(podUID=%v)", podUID)
}

func (s *stateMemory) ClearState() {
	logritelog.Default().Printf(">>> Entering ClearState()")
	s.Lock()
	defer s.Unlock()

	s.defaultCPUSet = cpuset.New()
	s.assignments = make(ContainerCPUAssignments)
	s.baselines = make(ContainerCPUBaselines)
	s.podAssignments = make(PodCPUAssignments)
	s.logger.V(2).Info("Cleared state")
	logritelog.Default().Printf("<<< Exiting ClearState()")
}
