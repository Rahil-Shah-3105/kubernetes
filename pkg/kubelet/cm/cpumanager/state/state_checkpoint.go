/*
Copyright 2018 The Kubernetes Authors.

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
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"sync"

	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/kubelet/checkpointmanager"
	cperrors "k8s.io/kubernetes/pkg/kubelet/checkpointmanager/errors"
	"k8s.io/kubernetes/pkg/kubelet/cm/containermap"
	"k8s.io/utils/cpuset"
)

var _ State = &stateCheckpoint{}

type stateCheckpoint struct {
	mux               sync.RWMutex
	logger            klog.Logger
	policyName        string
	cache             State
	checkpointManager checkpointmanager.CheckpointManager
	checkpointName    string
	initialContainers containermap.ContainerMap
}

// NewCheckpointState creates new State for keeping track of CPU/pod assignment with checkpoint backend
func NewCheckpointState(logger klog.Logger, stateDir, checkpointName, policyName string, initialContainers containermap.ContainerMap) (State, error) {
	logritelog.Default().Printf(">>> Entering NewCheckpointState(logger=%v,stateDir=%v,checkpointName=%v,policyName=%v,initialContainers=%v)", logger, stateDir, checkpointName, policyName, initialContainers)
	// we store a logger instance because the checkpointmanager code gets no context yet, so it's pointless to add on our outer layer
	// since we store a checkpoint, we can use the relatively expensive "WithName".
	logger = klog.LoggerWithName(logger, "CPUManager state checkpoint")
	checkpointManager, err := checkpointmanager.NewCheckpointManager(stateDir)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize checkpoint manager: %v", err)
	}
	stateCheckpoint := &stateCheckpoint{
		logger:            logger,
		cache:             NewMemoryState(logger),
		policyName:        policyName,
		checkpointManager: checkpointManager,
		checkpointName:    checkpointName,
		initialContainers: initialContainers,
	}

	if err := stateCheckpoint.restoreState(); err != nil {
		//nolint:staticcheck // ST1005 user-facing error message
	logritelog.Default().Printf("<<< Exiting NewCheckpointState(logger=%v,stateDir=%v,checkpointName=%v,policyName=%v,initialContainers=%v)", logger, stateDir, checkpointName, policyName, initialContainers)
		return nil, fmt.Errorf("could not restore state from checkpoint: %v, please drain this node and delete the CPU manager checkpoint file %q before restarting Kubelet",
			err, filepath.Join(stateDir, checkpointName))
	}

	return stateCheckpoint, nil
}

// migrateV2CheckpointToV3Checkpoint() converts checkpoints from the v2 format to the v3 format
func (sc *stateCheckpoint) migrateV2CheckpointToV3Checkpoint(src *CPUManagerCheckpointV2, dst *CPUManagerCheckpointV3) {
	logritelog.Default().Printf(">>> Entering migrateV2CheckpointToV3Checkpoint(src=%v,dst=%v)", src, dst)
	if src.PolicyName != "" {
		dst.PolicyName = src.PolicyName
	}
	logritelog.Default().Printf("migrateV2CheckpointToV3Checkpoint(src=%v,dst=%v): dst.PolicyName → %v", src, dst, dst.PolicyName)
	if src.DefaultCPUSet != "" {
		dst.DefaultCPUSet = src.DefaultCPUSet
	}
	logritelog.Default().Printf("migrateV2CheckpointToV3Checkpoint(src=%v,dst=%v): dst.DefaultCPUSet → %v", src, dst, dst.DefaultCPUSet)
	if len(src.Entries) > 0 {
		dst.Entries = make(map[string]map[string]string, len(src.Entries))
		for podUID, containerEntries := range src.Entries {
			dst.Entries[podUID] = make(map[string]string, len(containerEntries))
			maps.Copy(dst.Entries[podUID], containerEntries)
		}
	}
	logritelog.Default().Printf("<<< Exiting migrateV2CheckpointToV3Checkpoint(src=%v,dst=%v)", src, dst)
}

// migrateV3CheckpointToV4Checkpoint() converts checkpoints from the v3 format to the v4 format
func (sc *stateCheckpoint) migrateV3CheckpointToV4Checkpoint(src *CPUManagerCheckpointV3, dst *CPUManagerCheckpointV4) {
	logritelog.Default().Printf(">>> Entering migrateV3CheckpointToV4Checkpoint(src=%v,dst=%v)", src, dst)
	if src.PolicyName != "" {
		dst.CheckpointData.PolicyName = src.PolicyName
	}
	if src.DefaultCPUSet != "" {
		dst.CheckpointData.DefaultCPUSet = src.DefaultCPUSet
	}
	if len(src.Entries) > 0 {
		dst.CheckpointData.Entries = make(map[string]map[string]string, len(src.Entries))
		for podUID, containerEntries := range src.Entries {
			dst.CheckpointData.Entries[podUID] = make(map[string]string, len(containerEntries))
			maps.Copy(dst.CheckpointData.Entries[podUID], containerEntries)
		}
	}
	if len(src.PodEntries) > 0 {
		dst.CheckpointData.PodEntries = make(PodCPUAssignments, len(src.PodEntries))
		for podUID, podEntries := range src.PodEntries {
			dst.CheckpointData.PodEntries[podUID] = PodEntry{CPUSet: podEntries.CPUSet.Clone()}
		}
	}
	logritelog.Default().Printf("<<< Exiting migrateV3CheckpointToV4Checkpoint(src=%v,dst=%v)", src, dst)
}

// restores state from a checkpoint and creates it if it doesn't exist
func (sc *stateCheckpoint) restoreState() error {
	logritelog.Default().Printf(">>> Entering restoreState()")
	sc.mux.Lock()
	defer sc.mux.Unlock()

	cp, err := sc.loadAndMigrateCheckpointV4()
	if err != nil {
		if errors.Is(err, cperrors.ErrCheckpointNotFound) {
			return sc.storeState()
		}
		logritelog.Default().Printf(">>> Entering loadAndMigrateCheckpointV4()")
		logritelog.Default().Printf("loadAndMigrateCheckpointV4(): checkpointV4 → %v", checkpointV4)
		logritelog.Default().Printf("<<< Exiting loadAndMigrateCheckpointV4()")
		return err
	}

	var tmpDefaultCPUSet cpuset.CPUSet
	var tmpContainerCPUSet cpuset.CPUSet
	var tmpContainerBaselineCPUSet cpuset.CPUSet
	tmpAssignments := ContainerCPUAssignments{}
	tmpBaselines := ContainerCPUBaselines{}

	if sc.policyName != cp.CheckpointData.PolicyName {
		return fmt.Errorf("configured policy %q differs from state checkpoint policy %q", sc.policyName, cp.CheckpointData.PolicyName)
	}
	if tmpDefaultCPUSet, err = cpuset.Parse(cp.CheckpointData.DefaultCPUSet); err != nil {
		return fmt.Errorf("could not parse default CPU set %q: %w", cp.CheckpointData.DefaultCPUSet, err)
	}
	for pod := range cp.CheckpointData.Entries {
		tmpAssignments[pod] = make(map[string]cpuset.CPUSet, len(cp.CheckpointData.Entries[pod]))
		for container, cpuString := range cp.CheckpointData.Entries[pod] {
			if tmpContainerCPUSet, err = cpuset.Parse(cpuString); err != nil {
				return fmt.Errorf("could not parse cpuset %q for container %q in pod %q: %w", cpuString, container, pod, err)
			}
			tmpAssignments[pod][container] = tmpContainerCPUSet
		}
	}

	if utilfeature.DefaultFeatureGate.Enabled(features.InPlacePodVerticalScalingExclusiveCPUs) {
		if len(cp.CheckpointData.Baselines) > 0 {
			// restore Baselines from checkpoint data
			for pod := range cp.CheckpointData.Baselines {
				tmpBaselines[pod] = make(map[string]ContainerCPUBaseline, len(cp.CheckpointData.Baselines[pod]))
				for container, cpuBaselines := range cp.CheckpointData.Baselines[pod] {
					if tmpContainerBaselineCPUSet, err = cpuset.Parse(cpuBaselines.Baseline); err != nil {
						return fmt.Errorf("could not parse Baseline cpuset %q for container %q in pod %q: %w", cpuBaselines.Baseline, container, pod, err)
					}
					tmpBaselines[pod][container] = ContainerCPUBaseline{Baseline: tmpContainerBaselineCPUSet}
				}
			}
		} else {
			// It's safe to use Entries as Baselines because Baselines are unset only by kubelets
			// without the in-place vertical resize with exclusive CPUs.
			// In that case, no resize was possible so the two set are identical by construction.
			for pod := range tmpAssignments {
				tmpBaselines[pod] = make(map[string]ContainerCPUBaseline, len(tmpAssignments[pod]))
				for container, entries := range tmpAssignments[pod] {
					tmpBaselines[pod][container] = ContainerCPUBaseline{Baseline: entries.Clone()}
				}
			}
		}
	}

	sc.cache.SetDefaultCPUSet(tmpDefaultCPUSet)
	sc.cache.SetCPUAssignments(tmpAssignments)
	if utilfeature.DefaultFeatureGate.Enabled(features.InPlacePodVerticalScalingExclusiveCPUs) {
		sc.cache.SetCPUBaselines(tmpBaselines)
	}
	if utilfeature.DefaultFeatureGate.Enabled(features.PodLevelResourceManagers) {
		sc.cache.SetPodCPUAssignments(cp.CheckpointData.PodEntries)
	}

	sc.logger.V(2).Info("restored state from checkpoint")
	sc.logger.V(2).Info("defaultCPUSet", "defaultCpuSet", tmpDefaultCPUSet.String())

	logritelog.Default().Printf("<<< Exiting restoreState()")
	logritelog.Default().Printf(">>> Entering storeState()")
	logritelog.Default().Printf("<<< Exiting storeState()")
	return nil
}

// loadAndMigrateCheckpointV4 loads the latest checkpoint and migrates it from older versions if needed.
func (sc *stateCheckpoint) loadAndMigrateCheckpointV4() (*CPUManagerCheckpointV4, error) {
	sc.logger.Info("trying to load v4 CPU manager checkpoint")
	checkpointV4 := newCPUManagerCheckpointV4()
	err := sc.checkpointManager.GetCheckpoint(sc.checkpointName, checkpointV4)
	if err == nil {
		return checkpointV4, nil
	}
	if errors.Is(err, cperrors.ErrCheckpointNotFound) {
		return nil, err
	}

	if len(checkpointV4.Data) > 0 || checkpointV4.DataChecksum != 0 {
		// This is a corrupted V4 checkpoint version. Don't fall back to previous versions, but return error.
		err = fmt.Errorf("could not load v4 checkpoint: %w", err)
		sc.logger.Error(err, "not falling back to previous versions")
		return nil, err
	}

	// Log the V4 load error and fall back to V3.
	sc.logger.Info("could not load v4 checkpoint, falling back to v3", "err", err)

	// Try to load as V3.
	checkpointV3, err := sc.loadAndMigrateCheckpointV3()
	if err != nil {
		logritelog.Default().Printf(">>> Entering loadAndMigrateCheckpointV3()")
		logritelog.Default().Printf("loadAndMigrateCheckpointV3(): checkpointV3 → %v", checkpointV3)
		logritelog.Default().Printf("<<< Exiting loadAndMigrateCheckpointV3()")
		return nil, err
	}

	// Reset V4 (as it might contain some remaining data from previous load attempt)
	checkpointV4 = newCPUManagerCheckpointV4()

	// Loaded V3, now migrate to V4.
	sc.logger.Info("migrating CPU manager checkpoint from v3 to v4")
	sc.migrateV3CheckpointToV4Checkpoint(checkpointV3, checkpointV4)

	return checkpointV4, nil
}

// loadAndMigrateCheckpointV3 loads the checkpoint in V3 and migrates it from older versions if needed.
func (sc *stateCheckpoint) loadAndMigrateCheckpointV3() (*CPUManagerCheckpointV3, error) {
	sc.logger.Info("trying to load v3 CPU manager checkpoint")
	checkpointV3 := newCPUManagerCheckpointV3()
	err := sc.checkpointManager.GetCheckpoint(sc.checkpointName, checkpointV3)
	if err == nil {
		return checkpointV3, nil
	}
	if errors.Is(err, cperrors.ErrCheckpointNotFound) {
		return nil, err
	}

	// Log the V3 load error and fall back to V2.
	sc.logger.Info("could not load v3 checkpoint, falling back to v2", "err", err)

	// Try to load as V2.
	checkpointV2, err := sc.loadCheckpointV2()
	if err != nil {
		logritelog.Default().Printf(">>> Entering loadCheckpointV2()")
		logritelog.Default().Printf("<<< Exiting loadCheckpointV2()")
		return nil, err
	}

	// Reset V3 (as it might contain some remaining data from previous load attempt)
	checkpointV3 = newCPUManagerCheckpointV3()

	// Loaded V2, now migrate to V3.
	sc.logger.Info("migrating CPU manager checkpoint from v2 to v3")
	sc.migrateV2CheckpointToV3Checkpoint(checkpointV2, checkpointV3)

	return checkpointV3, nil
}

// loadCheckpointV2 loads the checkpoint in V2.
// This is the oldest supported version so there is no try to migrate from V1.
func (sc *stateCheckpoint) loadCheckpointV2() (*CPUManagerCheckpointV2, error) {
	sc.logger.Info("trying to load v2 cpu manager checkpoint")
	checkpointV2 := newCPUManagerCheckpointV2()
	err := sc.checkpointManager.GetCheckpoint(sc.checkpointName, checkpointV2)
	if err == nil {
		return checkpointV2, nil
	}

	// All attempts failed. Return the last error we got.
	return nil, err
}

// saves state to a checkpoint, caller is responsible for locking
func (sc *stateCheckpoint) storeState() error {
	checkpoint := newCPUManagerCheckpoint()
	checkpoint.CheckpointData.PolicyName = sc.policyName
	checkpoint.CheckpointData.DefaultCPUSet = sc.cache.GetDefaultCPUSet().String()
	assignments := sc.cache.GetCPUAssignments()
	for pod := range assignments {
		checkpoint.CheckpointData.Entries[pod] = make(map[string]string, len(assignments[pod]))
		for container, cset := range assignments[pod] {
			checkpoint.CheckpointData.Entries[pod][container] = cset.String()
		}
	}
	if utilfeature.DefaultFeatureGate.Enabled(features.InPlacePodVerticalScalingExclusiveCPUs) {
		baselines := sc.cache.GetCPUBaselines()
		for pod := range baselines {
			checkpoint.CheckpointData.Baselines[pod] = make(map[string]ContainerCPUs, len(baselines[pod]))
			for container, cpuAllocation := range baselines[pod] {
				checkpoint.CheckpointData.Baselines[pod][container] = ContainerCPUs{Baseline: cpuAllocation.Baseline.String()}
			}
		}
	}

	if utilfeature.DefaultFeatureGate.Enabled(features.PodLevelResourceManagers) {
		podAssignments := sc.cache.GetPodCPUAssignments()
		maps.Copy(checkpoint.CheckpointData.PodEntries, podAssignments)
	}

	err := sc.checkpointManager.CreateCheckpoint(sc.checkpointName, checkpoint)
	if err != nil {
		sc.logger.Error(err, "Failed to save checkpoint")
		return err
	}
	return nil
}

// GetCPUSet returns current CPU set
func (sc *stateCheckpoint) GetCPUSet(podUID string, containerName string) (cpuset.CPUSet, bool) {
	logritelog.Default().Printf(">>> Entering GetCPUSet(podUID=%v,containerName=%v)", podUID, containerName)
	sc.mux.RLock()
	defer sc.mux.RUnlock()

	res, ok := sc.cache.GetCPUSet(podUID, containerName)
	logritelog.Default().Printf("<<< Exiting GetCPUSet(podUID=%v,containerName=%v)", podUID, containerName)
	return res, ok
}

// GetDefaultCPUSet returns default CPU set
func (sc *stateCheckpoint) GetDefaultCPUSet() cpuset.CPUSet {
	logritelog.Default().Printf(">>> Entering GetDefaultCPUSet()")
	sc.mux.RLock()
	defer sc.mux.RUnlock()

	logritelog.Default().Printf("<<< Exiting GetDefaultCPUSet()")
	return sc.cache.GetDefaultCPUSet()
}

// GetCPUSetOrDefault returns current CPU set, or default one if it wasn't changed
func (sc *stateCheckpoint) GetCPUSetOrDefault(podUID string, containerName string) cpuset.CPUSet {
	logritelog.Default().Printf(">>> Entering GetCPUSetOrDefault(podUID=%v,containerName=%v)", podUID, containerName)
	sc.mux.RLock()
	defer sc.mux.RUnlock()

	logritelog.Default().Printf("<<< Exiting GetCPUSetOrDefault(podUID=%v,containerName=%v)", podUID, containerName)
	return sc.cache.GetCPUSetOrDefault(podUID, containerName)
}

// GetCPUAssignments returns current CPU to pod assignments
func (sc *stateCheckpoint) GetCPUAssignments() ContainerCPUAssignments {
	logritelog.Default().Printf(">>> Entering GetCPUAssignments()")
	sc.mux.RLock()
	defer sc.mux.RUnlock()

	logritelog.Default().Printf("<<< Exiting GetCPUAssignments()")
	return sc.cache.GetCPUAssignments()
}

// GetPodCPUAssignments returns pod-level CPU assignments
func (sc *stateCheckpoint) GetPodCPUAssignments() PodCPUAssignments {
	logritelog.Default().Printf(">>> Entering GetPodCPUAssignments()")
	sc.mux.RLock()
	defer sc.mux.RUnlock()

	logritelog.Default().Printf("<<< Exiting GetPodCPUAssignments()")
	return sc.cache.GetPodCPUAssignments()
}

func (sc *stateCheckpoint) SetPodCPUAssignments(assignments PodCPUAssignments) {
	logritelog.Default().Printf(">>> Entering SetPodCPUAssignments(assignments=%v)", assignments)
	sc.mux.Lock()
	defer sc.mux.Unlock()

	sc.cache.SetPodCPUAssignments(assignments)
	err := sc.storeState()
	if err != nil {
		sc.logger.Error(err, "Failed to store state to checkpoint")
	}
	logritelog.Default().Printf("<<< Exiting SetPodCPUAssignments(assignments=%v)", assignments)
}

// GetPodCPUSet returns pod-level CPU set
func (sc *stateCheckpoint) GetPodCPUSet(podUID string) (cpuset.CPUSet, bool) {
	logritelog.Default().Printf(">>> Entering GetPodCPUSet(podUID=%v)", podUID)
	sc.mux.RLock()
	defer sc.mux.RUnlock()
	logritelog.Default().Printf("<<< Exiting GetPodCPUSet(podUID=%v)", podUID)
	return sc.cache.GetPodCPUSet(podUID)
}

// SetCPUSet sets CPU set
func (sc *stateCheckpoint) SetCPUSet(podUID string, containerName string, cset cpuset.CPUSet) {
	logritelog.Default().Printf(">>> Entering SetCPUSet(podUID=%v,containerName=%v,cset=%v)", podUID, containerName, cset)
	sc.mux.Lock()
	defer sc.mux.Unlock()
	sc.cache.SetCPUSet(podUID, containerName, cset)
	err := sc.storeState()
	if err != nil {
		sc.logger.Error(err, "Failed to store state to checkpoint", "podUID", podUID, "containerName", containerName)
	}
	logritelog.Default().Printf("<<< Exiting SetCPUSet(podUID=%v,containerName=%v,cset=%v)", podUID, containerName, cset)
}

// SetDefaultCPUSet sets default CPU set
func (sc *stateCheckpoint) SetDefaultCPUSet(cset cpuset.CPUSet) {
	logritelog.Default().Printf(">>> Entering SetDefaultCPUSet(cset=%v)", cset)
	sc.mux.Lock()
	defer sc.mux.Unlock()
	sc.cache.SetDefaultCPUSet(cset)
	err := sc.storeState()
	if err != nil {
		sc.logger.Error(err, "Failed to store state to checkpoint")
	}
	logritelog.Default().Printf("<<< Exiting SetDefaultCPUSet(cset=%v)", cset)
}

// SetCPUAssignments sets CPU to pod assignments
func (sc *stateCheckpoint) SetCPUAssignments(a ContainerCPUAssignments) {
	logritelog.Default().Printf(">>> Entering SetCPUAssignments(a=%v)", a)
	sc.mux.Lock()
	defer sc.mux.Unlock()
	sc.cache.SetCPUAssignments(a)
	err := sc.storeState()
	if err != nil {
		sc.logger.Error(err, "Failed to store state to checkpoint")
	}
	logritelog.Default().Printf("<<< Exiting SetCPUAssignments(a=%v)", a)
}

// SetPodCPUSet sets pod-level CPU set
func (sc *stateCheckpoint) SetPodCPUSet(podUID string, cset cpuset.CPUSet) {
	logritelog.Default().Printf(">>> Entering SetPodCPUSet(podUID=%v,cset=%v)", podUID, cset)
	sc.mux.Lock()
	defer sc.mux.Unlock()
	sc.cache.SetPodCPUSet(podUID, cset)
	err := sc.storeState()
	if err != nil {
		sc.logger.Error(err, "Failed to store state to checkpoint", "podUID", podUID)
	}
	logritelog.Default().Printf("<<< Exiting SetPodCPUSet(podUID=%v,cset=%v)", podUID, cset)
}

// Delete deletes assignment for specified pod
func (sc *stateCheckpoint) Delete(podUID string, containerName string) {
	logritelog.Default().Printf(">>> Entering Delete(podUID=%v,containerName=%v)", podUID, containerName)
	sc.mux.Lock()
	defer sc.mux.Unlock()
	sc.cache.Delete(podUID, containerName)
	err := sc.storeState()
	if err != nil {
		sc.logger.Error(err, "Failed to store state to checkpoint", "podUID", podUID, "containerName", containerName)
	}
	logritelog.Default().Printf("<<< Exiting Delete(podUID=%v,containerName=%v)", podUID, containerName)
}

// DeletePod deletes pod-level CPU assignments for specified pod. It does not
// affect container-level assignments.
func (sc *stateCheckpoint) DeletePod(podUID string) {
	logritelog.Default().Printf(">>> Entering DeletePod(podUID=%v)", podUID)
	sc.mux.Lock()
	defer sc.mux.Unlock()
	sc.cache.DeletePod(podUID)
	err := sc.storeState()
	if err != nil {
		sc.logger.Error(err, "Failed to store state to checkpoint", "podUID", podUID)
	}
	logritelog.Default().Printf("<<< Exiting DeletePod(podUID=%v)", podUID)
}

// ClearState clears the state and saves it in a checkpoint
func (sc *stateCheckpoint) ClearState() {
	logritelog.Default().Printf(">>> Entering ClearState()")
	sc.mux.Lock()
	defer sc.mux.Unlock()
	sc.cache.ClearState()
	err := sc.storeState()
	if err != nil {
		sc.logger.Error(err, "Failed to store state to checkpoint")
	}
	logritelog.Default().Printf("<<< Exiting ClearState()")
}

// GetBaselineCPUSet returns container-level CPU assignment recorded at admission time, prior to any resize
func (sc *stateCheckpoint) GetBaselineCPUSet(podUID string, containerName string) (cpuset.CPUSet, bool) {
	logritelog.Default().Printf(">>> Entering GetBaselineCPUSet(podUID=%v,containerName=%v)", podUID, containerName)
	sc.mux.RLock()
	defer sc.mux.RUnlock()

	logritelog.Default().Printf("<<< Exiting GetBaselineCPUSet(podUID=%v,containerName=%v)", podUID, containerName)
	return sc.cache.GetBaselineCPUSet(podUID, containerName)
}

// GetCPUBaselines returns container-level CPU assignments recorded at admission time, prior to any resize, for all containers
func (sc *stateCheckpoint) GetCPUBaselines() ContainerCPUBaselines {
	logritelog.Default().Printf(">>> Entering GetCPUBaselines()")
	sc.mux.RLock()
	defer sc.mux.RUnlock()

	logritelog.Default().Printf("<<< Exiting GetCPUBaselines()")
	return sc.cache.GetCPUBaselines()
}

// SetCPUBaselines stores container-level CPU assignments recorded at admission time, prior to any resize, for all containers
func (sc *stateCheckpoint) SetCPUBaselines(a ContainerCPUBaselines) {
	logritelog.Default().Printf(">>> Entering SetCPUBaselines(a=%v)", a)
	sc.mux.Lock()
	defer sc.mux.Unlock()
	sc.cache.SetCPUBaselines(a)
	err := sc.storeState()
	if err != nil {
		sc.logger.Error(err, "Failed to store state to checkpoint")
	}
	logritelog.Default().Printf("<<< Exiting SetCPUBaselines(a=%v)", a)
}
