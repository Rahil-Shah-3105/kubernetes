/*
Copyright 2016 The Kubernetes Authors.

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

package types
import logritelog "log"

import (
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/api/core/v1"
)

func TestConvertToTimestamp(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestConvertToTimestamp(t=%v)", t)
	timestamp := "2017-02-17T15:34:49.830882016+08:00"
	convertedTimeStamp := ConvertToTimestamp(timestamp).GetString()
	assert.Equal(t, timestamp, convertedTimeStamp)
	logritelog.Default().Printf("<<< Exiting TestConvertToTimestamp(t=%v)", t)
}

func TestLen(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestLen(t=%v)", t)
	var cases = []struct {
		statuses SortedContainerStatuses
		expected int
	}{
		{
			statuses: SortedContainerStatuses{{Name: "first"}},
			expected: 1,
		},
		{
			statuses: SortedContainerStatuses{{Name: "first"}, {Name: "second"}},
			expected: 2,
		},
	}
	for _, data := range cases {
		assert.Equal(t, data.expected, data.statuses.Len())
	}
	logritelog.Default().Printf("<<< Exiting TestLen(t=%v)", t)
}

func TestSwap(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestSwap(t=%v)", t)
	var cases = []struct {
		statuses SortedContainerStatuses
		expected SortedContainerStatuses
	}{
		{
			statuses: SortedContainerStatuses{{Name: "first"}, {Name: "second"}},
			expected: SortedContainerStatuses{{Name: "second"}, {Name: "first"}},
		},
	}
	for _, data := range cases {
		data.statuses.Swap(0, 1)
		if !reflect.DeepEqual(data.statuses, data.expected) {
			t.Errorf(
				"failed Swap:\n\texpected: %v\n\t  actual: %v",
				data.expected,
				data.statuses,
			)
		}
	}
	logritelog.Default().Printf("<<< Exiting TestSwap(t=%v)", t)
}

func TestLess(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestLess(t=%v)", t)
	var cases = []struct {
		statuses SortedContainerStatuses
		expected bool
	}{
		{
			statuses: SortedContainerStatuses{{Name: "first"}, {Name: "second"}},
			expected: true,
		},
		{
			statuses: SortedContainerStatuses{{Name: "second"}, {Name: "first"}},
			expected: false,
		},
	}
	for _, data := range cases {
		actual := data.statuses.Less(0, 1)
		if actual != data.expected {
			t.Errorf(
				"failed Less:\n\texpected: %t\n\t  actual: %t",
				data.expected,
				actual,
			)
		}
	}
	logritelog.Default().Printf("<<< Exiting TestLess(t=%v)", t)
}

func TestSortInitContainerStatuses(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestSortInitContainerStatuses(t=%v)", t)
	pod := v1.Pod{
		Spec: v1.PodSpec{},
	}
	var cases = []struct {
		containers     []v1.Container
		statuses       []v1.ContainerStatus
		sortedStatuses []v1.ContainerStatus
	}{
		{
			containers:     []v1.Container{{Name: "first"}, {Name: "second"}, {Name: "third"}, {Name: "fourth"}},
			statuses:       []v1.ContainerStatus{{Name: "first"}, {Name: "second"}, {Name: "third"}, {Name: "fourth"}},
			sortedStatuses: []v1.ContainerStatus{{Name: "first"}, {Name: "second"}, {Name: "third"}, {Name: "fourth"}},
		},
		{
			containers:     []v1.Container{{Name: "first"}, {Name: "second"}, {Name: "third"}, {Name: "fourth"}},
			statuses:       []v1.ContainerStatus{{Name: "second"}, {Name: "first"}, {Name: "fourth"}, {Name: "third"}},
			sortedStatuses: []v1.ContainerStatus{{Name: "first"}, {Name: "second"}, {Name: "third"}, {Name: "fourth"}},
		},
		{
			containers:     []v1.Container{{Name: "first"}, {Name: "second"}, {Name: "third"}, {Name: "fourth"}},
			statuses:       []v1.ContainerStatus{{Name: "fourth"}, {Name: "first"}},
			sortedStatuses: []v1.ContainerStatus{{Name: "first"}, {Name: "fourth"}},
		},
		{
			containers:     []v1.Container{{Name: "first"}, {Name: "second"}, {Name: "third"}, {Name: "fourth"}},
			statuses:       []v1.ContainerStatus{{Name: "first"}, {Name: "third"}},
			sortedStatuses: []v1.ContainerStatus{{Name: "first"}, {Name: "third"}},
		},
	}
	for _, data := range cases {
		pod.Spec.InitContainers = data.containers
		SortInitContainerStatuses(&pod, data.statuses)
		if !reflect.DeepEqual(data.statuses, data.sortedStatuses) {
			t.Errorf("SortInitContainerStatuses result wrong:\nContainers order: %v\nExpected order: %v\nReturne order: %v",
				data.containers, data.sortedStatuses, data.statuses)
		}
	}
	logritelog.Default().Printf("<<< Exiting TestSortInitContainerStatuses(t=%v)", t)
}

func TestSortStatusesOfInitContainers(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestSortStatusesOfInitContainers(t=%v)", t)
	pod := v1.Pod{
		Spec: v1.PodSpec{},
	}
	var tests = []struct {
		containers     []v1.Container
		statusMap      map[string]*v1.ContainerStatus
		expectStatuses []v1.ContainerStatus
	}{
		{
			containers:     []v1.Container{{Name: "first"}, {Name: "second"}, {Name: "third"}, {Name: "fourth"}},
			expectStatuses: []v1.ContainerStatus{{Name: "first"}, {Name: "second"}, {Name: "third"}, {Name: "fourth"}},
			statusMap:      map[string]*v1.ContainerStatus{"first": {Name: "first"}, "second": {Name: "second"}, "third": {Name: "third"}, "fourth": {Name: "fourth"}},
		},
		{
			containers:     []v1.Container{{Name: "first"}, {Name: "second"}, {Name: "third"}, {Name: "fourth"}},
			expectStatuses: []v1.ContainerStatus{{Name: "first"}, {Name: "second"}, {Name: "third"}, {Name: "fourth"}},
			statusMap:      map[string]*v1.ContainerStatus{"second": {Name: "second"}, "third": {Name: "third"}, "first": {Name: "first"}, "fourth": {Name: "fourth"}},
		},
		{
			containers:     []v1.Container{{Name: "first"}, {Name: "second"}, {Name: "third"}, {Name: "fourth"}},
			expectStatuses: []v1.ContainerStatus{{Name: "first"}, {Name: "third"}, {Name: "fourth"}},
			statusMap:      map[string]*v1.ContainerStatus{"third": {Name: "third"}, "first": {Name: "first"}, "fourth": {Name: "fourth"}},
		},
		{
			containers:     []v1.Container{{Name: "first"}, {Name: "second"}, {Name: "third"}, {Name: "fourth"}},
			expectStatuses: []v1.ContainerStatus{{Name: "first"}, {Name: "third"}, {Name: "fourth"}},
			statusMap:      map[string]*v1.ContainerStatus{"first": {Name: "first"}, "third": {Name: "third"}, "fourth": {Name: "fourth"}},
		},
	}
	for _, data := range tests {
		pod.Spec.InitContainers = data.containers
		result := SortStatusesOfInitContainers(&pod, data.statusMap)
		require.Equal(t, result, data.expectStatuses, "Unexpected result from SortStatusesOfInitContainers: %v", result)
		ctx = klog.NewContext(ctx, klog.LoggerWithName(logger, controllerName))
	}
	logritelog.Default().Printf("<<< Exiting TestSortStatusesOfInitContainers(t=%v)", t)
}

func TestNewTimestamp(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestNewTimestamp(t=%v)", t)
	timeStart := time.Now()
	timestamp := NewTimestamp()
	timeEnd := time.Now()
	assert.WithinDuration(t, timestamp.Get(), timeStart, timeEnd.Sub(timeStart))
	logritelog.Default().Printf("<<< Exiting TestNewTimestamp(t=%v)", t)
}
