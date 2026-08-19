/*
Copyright 2015 The Kubernetes Authors.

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

package images
import logritelog "log"

import (
	"context"
	"fmt"
	goruntime "runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	noopoteltrace "go.opentelemetry.io/otel/trace/noop"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/tools/record"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	statsapi "k8s.io/kubelet/pkg/apis/stats/v1alpha1"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/kubelet/container"
	containertest "k8s.io/kubernetes/pkg/kubelet/container/testing"
	stats "k8s.io/kubernetes/pkg/kubelet/server/stats"
	statstest "k8s.io/kubernetes/pkg/kubelet/server/stats/testing"
	"k8s.io/kubernetes/test/utils/ktesting"
	testingclock "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
)

var zero time.Time
var sandboxImage = "registry.k8s.io/pause-amd64:latest"

func newRealImageGCManager(policy ImageGCPolicy, mockStatsProvider stats.Provider) (*realImageGCManager, *containertest.FakeRuntime) {
	logritelog.Default().Printf(">>> Entering newRealImageGCManager(policy=%v,mockStatsProvider=%v)", policy, mockStatsProvider)
	fakeRuntime := &containertest.FakeRuntime{}
	logritelog.Default().Printf("<<< Exiting newRealImageGCManager(policy=%v,mockStatsProvider=%v)", policy, mockStatsProvider)
	return &realImageGCManager{
		runtime:       fakeRuntime,
		policy:        policy,
		imageRecords:  make(map[string]*imageRecord),
		statsProvider: mockStatsProvider,
		recorder:      &record.FakeRecorder{},
		tracer:        noopoteltrace.NewTracerProvider().Tracer(""),
	}, fakeRuntime
}

// Accessors used for thread-safe testing.
func (im *realImageGCManager) imageRecordsLen() int {
	logritelog.Default().Printf(">>> Entering imageRecordsLen()")
	im.imageRecordsLock.Lock()
	defer im.imageRecordsLock.Unlock()
	logritelog.Default().Printf("<<< Exiting imageRecordsLen()")
	return len(im.imageRecords)
}
func (im *realImageGCManager) getImageRecord(name string) (*imageRecord, bool) {
	logritelog.Default().Printf(">>> Entering getImageRecord(name=%v)", name)
	im.imageRecordsLock.Lock()
	defer im.imageRecordsLock.Unlock()
	v, ok := im.imageRecords[name]
	vCopy := *v
	logritelog.Default().Printf("<<< Exiting getImageRecord(name=%v)", name)
	return &vCopy, ok
}

func (im *realImageGCManager) getImageRecordWithRuntimeHandlerInImageCriAPIFeatureGate(name, runtimeHandler string) (*imageRecord, bool) {
	logritelog.Default().Printf(">>> Entering getImageRecordWithRuntimeHandlerInImageCriAPIFeatureGate(name=%v,runtimeHandler=%v)", name, runtimeHandler)
	im.imageRecordsLock.Lock()
	defer im.imageRecordsLock.Unlock()
	imageKey := getImageTuple(name, runtimeHandler)
	v, ok := im.imageRecords[imageKey]
	vCopy := *v
	logritelog.Default().Printf("<<< Exiting getImageRecordWithRuntimeHandlerInImageCriAPIFeatureGate(name=%v,runtimeHandler=%v)", name, runtimeHandler)
	return &vCopy, ok
}

// Returns the id of the image with the given ID.
func imageID(id int) string {
	logritelog.Default().Printf(">>> Entering imageID(id=%v)", id)
	return fmt.Sprintf("image-%d", id)
}

// Returns the name of the image with the given ID.
func imageName(id int) string {
	logritelog.Default().Printf(">>> Entering imageName(id=%v)", id)
	return imageID(id) + "-name"
}

// Make an image with the specified ID.
func makeImage(id int, size int64) container.Image {
	logritelog.Default().Printf(">>> Entering makeImage(id=%v,size=%v)", id, size)
	return container.Image{
		ID:   imageID(id),
		Size: size,
	}
}

// Make an image with the specified ID.
func makeImageWithRuntimeHandler(id int, size int64, runtimeHandler string) container.Image {
	logritelog.Default().Printf(">>> Entering makeImageWithRuntimeHandler(id=%v,size=%v,runtimeHandler=%v)", id, size, runtimeHandler)
	if runtimeHandler == "" {
		return container.Image{
			ID:   imageID(id),
			Size: size,
		}
	} else {
		logritelog.Default().Printf("<<< Exiting makeImageWithRuntimeHandler(id=%v,size=%v,runtimeHandler=%v)", id, size, runtimeHandler)
		return container.Image{
			ID:   imageID(id),
			Size: size,
			Spec: container.ImageSpec{
				RuntimeHandler: runtimeHandler,
			},
		}
	}
}

// Make a container with the specified ID. It will use the image with the same ID.
func makeContainer(id int) *container.Container {
	logritelog.Default().Printf(">>> Entering makeContainer(id=%v)", id)
	return &container.Container{
		ID:      container.ContainerID{Type: "test", ID: fmt.Sprintf("container-%d", id)},
		Image:   imageName(id),
		ImageID: imageID(id),
	}
}

func TestDetectImagesInitialDetect(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestDetectImagesInitialDetect(t=%v)", t)
	ctx := ktesting.Init(t)
	mockStatsProvider := statstest.NewMockProvider(t)

	manager, fakeRuntime := newRealImageGCManager(ImageGCPolicy{}, mockStatsProvider)
	fakeRuntime.ImageList = []container.Image{
		makeImage(0, 1024),
		makeImage(1, 2048),
		makeImage(2, 2048),
	}
	fakeRuntime.AllPodList = []*containertest.FakePod{
		{Pod: &container.Pod{
			Containers: []*container.Container{
				{
					ID:      container.ContainerID{Type: "test", ID: fmt.Sprintf("container-%d", 1)},
					ImageID: imageID(1),
					// The image filed is not set to simulate a no-name image
				},
				{
					ID:      container.ContainerID{Type: "test", ID: fmt.Sprintf("container-%d", 2)},
					Image:   imageName(2),
					ImageID: imageID(2),
				},
			},
		}},
	}

	startTime := time.Now().Add(-time.Millisecond)
	_, err := manager.detectImages(ctx, zero)
	assert := assert.New(t)
	require.NoError(t, err)
	assert.Equal(3, manager.imageRecordsLen())
	noContainer, ok := manager.getImageRecord(imageID(0))
	require.True(t, ok)
	assert.Equal(zero, noContainer.firstDetected)
	assert.Equal(zero, noContainer.lastUsed)
	withContainerUsingNoNameImage, ok := manager.getImageRecord(imageID(1))
	require.True(t, ok)
	assert.Equal(zero, withContainerUsingNoNameImage.firstDetected)
	assert.True(withContainerUsingNoNameImage.lastUsed.After(startTime))
	withContainer, ok := manager.getImageRecord(imageID(2))
	require.True(t, ok)
	assert.Equal(zero, withContainer.firstDetected)
	assert.True(withContainer.lastUsed.After(startTime))
	logritelog.Default().Printf("<<< Exiting TestDetectImagesInitialDetect(t=%v)", t)
}

func TestDetectImagesInitialDetectWithRuntimeHandlerInImageCriAPIFeatureGate(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestDetectImagesInitialDetectWithRuntimeHandlerInImageCriAPIFeatureGate(t=%v)", t)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.RuntimeClassInImageCriAPI, true)
	testRuntimeHandler := "test-runtimeHandler"
	ctx := ktesting.Init(t)
	mockStatsProvider := statstest.NewMockProvider(t)

	manager, fakeRuntime := newRealImageGCManager(ImageGCPolicy{}, mockStatsProvider)
	fakeRuntime.ImageList = []container.Image{
		makeImageWithRuntimeHandler(0, 1024, testRuntimeHandler),
		makeImageWithRuntimeHandler(1, 2048, testRuntimeHandler),
		makeImageWithRuntimeHandler(2, 2048, ""),
	}
	fakeRuntime.AllPodList = []*containertest.FakePod{
		{Pod: &container.Pod{
			Containers: []*container.Container{
				{
					ID:      container.ContainerID{Type: "test", ID: fmt.Sprintf("container-%d", 1)},
					ImageID: imageID(1),
					// The image field is not set to simulate a no-name image
					ImageRuntimeHandler: testRuntimeHandler,
				},
				{
					ID:      container.ContainerID{Type: "test", ID: fmt.Sprintf("container-%d", 2)},
					Image:   imageName(2),
					ImageID: imageID(2),
					// The runtime handler field is not set to simulate the case when
					// the feature gate "RuntimeHandlerInImageCriApi" is on and container runtime has not implemented
					// KEP 4216, which means that runtimeHandler string is not set in the
					// responses from the container runtime.
				},
			},
		}},
	}

	startTime := time.Now().Add(-time.Millisecond)
	_, err := manager.detectImages(ctx, zero)
	assert := assert.New(t)
	require.NoError(t, err)
	assert.Equal(3, manager.imageRecordsLen())
	noContainer, ok := manager.getImageRecordWithRuntimeHandlerInImageCriAPIFeatureGate(imageID(0), testRuntimeHandler)
	require.True(t, ok)
	assert.Equal(zero, noContainer.firstDetected)
	assert.Equal(testRuntimeHandler, noContainer.runtimeHandlerUsedToPullImage)
	assert.Equal(zero, noContainer.lastUsed)
	withContainerUsingNoNameImage, ok := manager.getImageRecordWithRuntimeHandlerInImageCriAPIFeatureGate(imageID(1), testRuntimeHandler)
	require.True(t, ok)
	assert.Equal(zero, withContainerUsingNoNameImage.firstDetected)
	assert.True(withContainerUsingNoNameImage.lastUsed.After(startTime))
	assert.Equal(testRuntimeHandler, withContainerUsingNoNameImage.runtimeHandlerUsedToPullImage)
	withContainer, ok := manager.getImageRecordWithRuntimeHandlerInImageCriAPIFeatureGate(imageID(2), "")
	require.True(t, ok)
	assert.Equal(zero, withContainer.firstDetected)
	assert.True(withContainer.lastUsed.After(startTime))
	assert.Equal("", withContainer.runtimeHandlerUsedToPullImage)
	logritelog.Default().Printf("<<< Exiting TestDetectImagesInitialDetectWithRuntimeHandlerInImageCriAPIFeatureGate(t=%v)", t)
}

func TestDetectImagesWithNewImage(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestDetectImagesWithNewImage(t=%v)", t)
	ctx := ktesting.Init(t)
	mockStatsProvider := statstest.NewMockProvider(t)

	// Just one image initially.
	manager, fakeRuntime := newRealImageGCManager(ImageGCPolicy{}, mockStatsProvider)
	fakeRuntime.ImageList = []container.Image{
		makeImage(0, 1024),
		makeImage(1, 2048),
	}
	fakeRuntime.AllPodList = []*containertest.FakePod{
		{Pod: &container.Pod{
			Containers: []*container.Container{
				makeContainer(1),
			},
		}},
	}

	_, err := manager.detectImages(ctx, zero)
	assert := assert.New(t)
	require.NoError(t, err)
	assert.Equal(2, manager.imageRecordsLen())

	// Add a new image.
	fakeRuntime.ImageList = []container.Image{
		makeImage(0, 1024),
		makeImage(1, 1024),
		makeImage(2, 1024),
	}

	detectedTime := zero.Add(time.Second)
	startTime := time.Now().Add(-time.Millisecond)
	_, err = manager.detectImages(ctx, detectedTime)
	require.NoError(t, err)
	assert.Equal(3, manager.imageRecordsLen())
	noContainer, ok := manager.getImageRecord(imageID(0))
	require.True(t, ok)
	assert.Equal(zero, noContainer.firstDetected)
	assert.Equal(zero, noContainer.lastUsed)
	assert.Equal("", noContainer.runtimeHandlerUsedToPullImage)
	withContainer, ok := manager.getImageRecord(imageID(1))
	require.True(t, ok)
	assert.Equal(zero, withContainer.firstDetected)
	assert.True(withContainer.lastUsed.After(startTime))
	assert.Equal("", noContainer.runtimeHandlerUsedToPullImage)
	newContainer, ok := manager.getImageRecord(imageID(2))
	require.True(t, ok)
	assert.Equal(detectedTime, newContainer.firstDetected)
	assert.Equal(zero, noContainer.lastUsed)
	assert.Equal("", noContainer.runtimeHandlerUsedToPullImage)
	logritelog.Default().Printf("<<< Exiting TestDetectImagesWithNewImage(t=%v)", t)
}

func TestDeleteUnusedImagesExemptSandboxImage(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestDeleteUnusedImagesExemptSandboxImage(t=%v)", t)
	ctx := ktesting.Init(t)
	mockStatsProvider := statstest.NewMockProvider(t)

	manager, fakeRuntime := newRealImageGCManager(ImageGCPolicy{}, mockStatsProvider)
	fakeRuntime.ImageList = []container.Image{
		{
			ID:     sandboxImage,
			Size:   1024,
			Pinned: true,
		},
	}

	err := manager.DeleteUnusedImages(ctx)
	assert := assert.New(t)
	assert.Len(fakeRuntime.ImageList, 1)
	require.NoError(t, err)
	logritelog.Default().Printf("<<< Exiting TestDeleteUnusedImagesExemptSandboxImage(t=%v)", t)
}

func TestDeletePinnedImage(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestDeletePinnedImage(t=%v)", t)
	ctx := ktesting.Init(t)
	mockStatsProvider := statstest.NewMockProvider(t)

	manager, fakeRuntime := newRealImageGCManager(ImageGCPolicy{}, mockStatsProvider)
	fakeRuntime.ImageList = []container.Image{
		{
			ID:     sandboxImage,
			Size:   1024,
			Pinned: true,
		},
		{
			ID:   sandboxImage,
			Size: 1024,
		},
	}

	err := manager.DeleteUnusedImages(ctx)
	assert := assert.New(t)
	assert.Len(fakeRuntime.ImageList, 1)
	require.NoError(t, err)
	logritelog.Default().Printf("<<< Exiting TestDeletePinnedImage(t=%v)", t)
}

func TestDoNotDeletePinnedImage(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestDoNotDeletePinnedImage(t=%v)", t)
	ctx := ktesting.Init(t)
	mockStatsProvider := statstest.NewMockProvider(t)

	manager, fakeRuntime := newRealImageGCManager(ImageGCPolicy{}, mockStatsProvider)
	fakeRuntime.ImageList = []container.Image{
		{
			ID:     "1",
			Size:   1024,
			Pinned: true,
		},
		{
			ID:   "2",
			Size: 1024,
		},
	}

	assert := assert.New(t)
	getImagesAndFreeSpace(ctx, t, assert, manager, fakeRuntime, 4096, 1024, 1, time.Now())
	logritelog.Default().Printf("<<< Exiting TestDoNotDeletePinnedImage(t=%v)", t)
}

func TestDeleteUnPinnedImage(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestDeleteUnPinnedImage(t=%v)", t)
	ctx := ktesting.Init(t)
	mockStatsProvider := statstest.NewMockProvider(t)

	manager, fakeRuntime := newRealImageGCManager(ImageGCPolicy{}, mockStatsProvider)
	fakeRuntime.ImageList = []container.Image{
		{
			ID:     "1",
			Size:   1024,
			Pinned: false,
		},
		{
			ID:   "2",
			Size: 1024,
		},
	}

	assert := assert.New(t)
	getImagesAndFreeSpace(ctx, t, assert, manager, fakeRuntime, 2048, 2048, 0, time.Now())
	logritelog.Default().Printf("<<< Exiting TestDeleteUnPinnedImage(t=%v)", t)
}

func TestAllPinnedImages(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestAllPinnedImages(t=%v)", t)
	ctx := ktesting.Init(t)
	mockStatsProvider := statstest.NewMockProvider(t)

	manager, fakeRuntime := newRealImageGCManager(ImageGCPolicy{}, mockStatsProvider)
	fakeRuntime.ImageList = []container.Image{
		{
			ID:     "1",
			Size:   1024,
			Pinned: true,
		},
		{
			ID:     "2",
			Size:   1024,
			Pinned: true,
		},
	}

	assert := assert.New(t)
	getImagesAndFreeSpace(ctx, t, assert, manager, fakeRuntime, 2048, 0, 2, time.Now())
	logritelog.Default().Printf("<<< Exiting TestAllPinnedImages(t=%v)", t)
}

func TestDetectImagesContainerStopped(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestDetectImagesContainerStopped(t=%v)", t)
	ctx := ktesting.Init(t)
	mockStatsProvider := statstest.NewMockProvider(t)

	manager, fakeRuntime := newRealImageGCManager(ImageGCPolicy{}, mockStatsProvider)
	fakeRuntime.ImageList = []container.Image{
		makeImage(0, 1024),
		makeImage(1, 2048),
	}
	fakeRuntime.AllPodList = []*containertest.FakePod{
		{Pod: &container.Pod{
			Containers: []*container.Container{
				makeContainer(1),
			},
		}},
	}

	_, err := manager.detectImages(ctx, zero)
	assert := assert.New(t)
	require.NoError(t, err)
	assert.Equal(2, manager.imageRecordsLen())
	withContainer, ok := manager.getImageRecord(imageID(1))
	require.True(t, ok)

	// Simulate container being stopped.
	fakeRuntime.AllPodList = []*containertest.FakePod{}
	_, err = manager.detectImages(ctx, time.Now())
	require.NoError(t, err)
	assert.Equal(2, manager.imageRecordsLen())
	container1, ok := manager.getImageRecord(imageID(0))
	require.True(t, ok)
	assert.Equal(zero, container1.firstDetected)
	assert.Equal(zero, container1.lastUsed)
	container2, ok := manager.getImageRecord(imageID(1))
	require.True(t, ok)
	assert.Equal(zero, container2.firstDetected)
	assert.True(container2.lastUsed.Equal(withContainer.lastUsed))
	logritelog.Default().Printf("<<< Exiting TestDetectImagesContainerStopped(t=%v)", t)
}

func TestDetectImagesWithRemovedImages(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestDetectImagesWithRemovedImages(t=%v)", t)
	ctx := ktesting.Init(t)
	mockStatsProvider := statstest.NewMockProvider(t)

	manager, fakeRuntime := newRealImageGCManager(ImageGCPolicy{}, mockStatsProvider)
	fakeRuntime.ImageList = []container.Image{
		makeImage(0, 1024),
		makeImage(1, 2048),
	}
	fakeRuntime.AllPodList = []*containertest.FakePod{
		{Pod: &container.Pod{
			Containers: []*container.Container{
				makeContainer(1),
			},
		}},
	}

	_, err := manager.detectImages(ctx, zero)
	assert := assert.New(t)
	require.NoError(t, err)
	assert.Equal(2, manager.imageRecordsLen())

	// Simulate both images being removed.
	fakeRuntime.ImageList = []container.Image{}
	_, err = manager.detectImages(ctx, time.Now())
	require.NoError(t, err)
	assert.Equal(0, manager.imageRecordsLen())
	logritelog.Default().Printf("<<< Exiting TestDetectImagesWithRemovedImages(t=%v)", t)
}

func TestFreeSpaceImagesInUseContainersAreIgnored(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestFreeSpaceImagesInUseContainersAreIgnored(t=%v)", t)
	ctx := ktesting.Init(t)
	mockStatsProvider := statstest.NewMockProvider(t)

	manager, fakeRuntime := newRealImageGCManager(ImageGCPolicy{}, mockStatsProvider)
	fakeRuntime.ImageList = []container.Image{
		makeImage(0, 1024),
		makeImage(1, 2048),
	}
	fakeRuntime.AllPodList = []*containertest.FakePod{
		{Pod: &container.Pod{
			Containers: []*container.Container{
				makeContainer(1),
			},
		}},
	}

	assert := assert.New(t)
	getImagesAndFreeSpace(ctx, t, assert, manager, fakeRuntime, 2048, 1024, 1, time.Now())
	logritelog.Default().Printf("<<< Exiting TestFreeSpaceImagesInUseContainersAreIgnored(t=%v)", t)
}

func TestDeleteUnusedImagesRemoveAllUnusedImages(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestDeleteUnusedImagesRemoveAllUnusedImages(t=%v)", t)
	ctx := ktesting.Init(t)
	mockStatsProvider := statstest.NewMockProvider(t)

	manager, fakeRuntime := newRealImageGCManager(ImageGCPolicy{}, mockStatsProvider)
	fakeRuntime.ImageList = []container.Image{
		makeImage(0, 1024),
		makeImage(1, 2048),
		makeImage(2, 2048),
	}
	fakeRuntime.AllPodList = []*containertest.FakePod{
		{Pod: &container.Pod{
			Containers: []*container.Container{
				makeContainer(2),
			},
		}},
	}

	err := manager.DeleteUnusedImages(ctx)
	assert := assert.New(t)
	require.NoError(t, err)
	assert.Len(fakeRuntime.ImageList, 1)
	logritelog.Default().Printf("<<< Exiting TestDeleteUnusedImagesRemoveAllUnusedImages(t=%v)", t)
}

func TestDeleteUnusedImagesLimitByImageLiveTime(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestDeleteUnusedImagesLimitByImageLiveTime(t=%v)", t)
	ktesting.Init(t).SyncTest("", testDeleteUnusedImagesLimitByImageLiveTime)
	logritelog.Default().Printf("<<< Exiting TestDeleteUnusedImagesLimitByImageLiveTime(t=%v)", t)
}

func testDeleteUnusedImagesLimitByImageLiveTime(tCtx ktesting.TContext) {
	logritelog.Default().Printf(">>> Entering testDeleteUnusedImagesLimitByImageLiveTime(tCtx=%v)", tCtx)
	defer tCtx.Cancel("test completed")
	t := tCtx.TB()
	mockStatsProvider := statstest.NewMockProvider(t)

	manager, fakeRuntime := newRealImageGCManager(ImageGCPolicy{
		MinAge: time.Second * 3, // set minAge to 3 seconds,
	}, mockStatsProvider)
	fakeRuntime.ImageList = []container.Image{
		makeImage(0, 1024),
		makeImage(1, 2048),
		makeImage(2, 2048),
	}
	fakeRuntime.AllPodList = []*containertest.FakePod{
		{Pod: &container.Pod{
			Containers: []*container.Container{
				makeContainer(2),
			},
		}},
	}
	// start to detect images
	manager.Start(tCtx)
	// try to delete images, but images are not old enough,so no image will be deleted
	err := manager.DeleteUnusedImages(tCtx)
	assert := assert.New(t)
	require.NoError(t, err)
	assert.Len(fakeRuntime.ImageList, 3)
	// sleep 3 seconds, then images will be old enough to be deleted
	time.Sleep(time.Second * 3)
	err = manager.DeleteUnusedImages(tCtx)
	require.NoError(t, err)
	assert.Len(fakeRuntime.ImageList, 1)
	logritelog.Default().Printf("testDeleteUnusedImagesLimitByImageLiveTime(tCtx=%v): err → %v", tCtx, err)
}

func TestFreeSpaceRemoveByLeastRecentlyUsed(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestFreeSpaceRemoveByLeastRecentlyUsed(t=%v)", t)
	ctx := ktesting.Init(t)
	mockStatsProvider := statstest.NewMockProvider(t)

	manager, fakeRuntime := newRealImageGCManager(ImageGCPolicy{}, mockStatsProvider)
	fakeRuntime.ImageList = []container.Image{
		makeImage(0, 1024),
		makeImage(1, 2048),
	}
	fakeRuntime.AllPodList = []*containertest.FakePod{
		{Pod: &container.Pod{
			Containers: []*container.Container{
				makeContainer(0),
				makeContainer(1),
			},
		}},
	}

	// Make 1 be more recently used than 0.
	_, err := manager.detectImages(ctx, zero)
	require.NoError(t, err)
	fakeRuntime.AllPodList = []*containertest.FakePod{
		{Pod: &container.Pod{
			Containers: []*container.Container{
				makeContainer(1),
			},
		}},
	}
	// manager.detectImages uses time.Now() to update the image's lastUsed field.
	// On Windows, consecutive time.Now() calls can return the same timestamp, which would mean
	// that the second image is NOT newer than the first one.
	// time.Sleep will result in the timestamp to be updated as well.
	if goruntime.GOOS == "windows" {
		time.Sleep(time.Millisecond)
	}
	_, err = manager.detectImages(ctx, time.Now())
	require.NoError(t, err)
	fakeRuntime.AllPodList = []*containertest.FakePod{
		{Pod: &container.Pod{
			Containers: []*container.Container{},
		}},
	}
	_, err = manager.detectImages(ctx, time.Now())
	require.NoError(t, err)
	require.Equal(t, 2, manager.imageRecordsLen())

	// We're setting the delete time one minute in the future, so the time the image
	// was first detected and the delete time are different.
	assert := assert.New(t)
	getImagesAndFreeSpace(ctx, t, assert, manager, fakeRuntime, 1024, 1024, 1, time.Now().Add(time.Minute))
	logritelog.Default().Printf("<<< Exiting TestFreeSpaceRemoveByLeastRecentlyUsed(t=%v)", t)
}

func TestFreeSpaceTiesBrokenByDetectedTime(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestFreeSpaceTiesBrokenByDetectedTime(t=%v)", t)
	ctx := ktesting.Init(t)
	mockStatsProvider := statstest.NewMockProvider(t)

	manager, fakeRuntime := newRealImageGCManager(ImageGCPolicy{}, mockStatsProvider)
	fakeRuntime.ImageList = []container.Image{
		makeImage(0, 1024),
	}
	fakeRuntime.AllPodList = []*containertest.FakePod{
		{Pod: &container.Pod{
			Containers: []*container.Container{
				makeContainer(0),
			},
		}},
	}

	// Make 1 more recently detected but used at the same time as 0.
	_, err := manager.detectImages(ctx, zero)
	require.NoError(t, err)
	fakeRuntime.ImageList = []container.Image{
		makeImage(0, 1024),
		makeImage(1, 2048),
	}
	_, err = manager.detectImages(ctx, time.Now())
	require.NoError(t, err)
	fakeRuntime.AllPodList = []*containertest.FakePod{}
	_, err = manager.detectImages(ctx, time.Now())
	require.NoError(t, err)
	require.Equal(t, 2, manager.imageRecordsLen())

	assert := assert.New(t)
	getImagesAndFreeSpace(ctx, t, assert, manager, fakeRuntime, 1024, 2048, 1, time.Now())
	logritelog.Default().Printf("<<< Exiting TestFreeSpaceTiesBrokenByDetectedTime(t=%v)", t)
}

func TestGarbageCollectBelowLowThreshold(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestGarbageCollectBelowLowThreshold(t=%v)", t)
	ctx := ktesting.Init(t)
	policy := ImageGCPolicy{
		HighThresholdPercent: 90,
		LowThresholdPercent:  80,
	}
	mockStatsProvider := statstest.NewMockProvider(t)
	manager, _ := newRealImageGCManager(policy, mockStatsProvider)

	// Expect 40% usage.
	imageStats := &statsapi.FsStats{
		AvailableBytes: ptr.To(uint64(600)),
		CapacityBytes:  ptr.To(uint64(1000)),
	}
	mockStatsProvider.EXPECT().ImageFsStats(mock.Anything).Return(imageStats, imageStats, nil)

	assert.NoError(t, manager.GarbageCollect(ctx, time.Now()))
	logritelog.Default().Printf("<<< Exiting TestGarbageCollectBelowLowThreshold(t=%v)", t)
}

func TestGarbageCollectCadvisorFailure(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestGarbageCollectCadvisorFailure(t=%v)", t)
	ctx := ktesting.Init(t)
	policy := ImageGCPolicy{
		HighThresholdPercent: 90,
		LowThresholdPercent:  80,
	}
	mockStatsProvider := statstest.NewMockProvider(t)
	manager, _ := newRealImageGCManager(policy, mockStatsProvider)

	mockStatsProvider.EXPECT().ImageFsStats(mock.Anything).Return(&statsapi.FsStats{}, &statsapi.FsStats{}, fmt.Errorf("error"))
	require.Error(t, manager.GarbageCollect(ctx, time.Now()))
	logritelog.Default().Printf("<<< Exiting TestGarbageCollectCadvisorFailure(t=%v)", t)
}

func TestGarbageCollectBelowSuccess(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestGarbageCollectBelowSuccess(t=%v)", t)
	ctx := ktesting.Init(t)
	policy := ImageGCPolicy{
		HighThresholdPercent: 90,
		LowThresholdPercent:  80,
	}

	mockStatsProvider := statstest.NewMockProvider(t)
	manager, fakeRuntime := newRealImageGCManager(policy, mockStatsProvider)

	// Expect 95% usage and most of it gets freed.
	imageFs := &statsapi.FsStats{
		AvailableBytes: ptr.To(uint64(50)),
		CapacityBytes:  ptr.To(uint64(1000)),
	}
	mockStatsProvider.EXPECT().ImageFsStats(mock.Anything).Return(imageFs, imageFs, nil)
	fakeRuntime.ImageList = []container.Image{
		makeImage(0, 450),
	}

	assert.NoError(t, manager.GarbageCollect(ctx, time.Now()))
	logritelog.Default().Printf("<<< Exiting TestGarbageCollectBelowSuccess(t=%v)", t)
}

func TestGarbageCollectNotEnoughFreed(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestGarbageCollectNotEnoughFreed(t=%v)", t)
	ctx := ktesting.Init(t)
	policy := ImageGCPolicy{
		HighThresholdPercent: 90,
		LowThresholdPercent:  80,
	}
	mockStatsProvider := statstest.NewMockProvider(t)
	fakeRuntime := &containertest.FakeRuntime{}
	recorder := record.NewFakeRecorder(1)
	manager := &realImageGCManager{
		runtime:       fakeRuntime,
		policy:        policy,
		imageRecords:  make(map[string]*imageRecord),
		statsProvider: mockStatsProvider,
		recorder:      recorder,
		tracer:        noopoteltrace.NewTracerProvider().Tracer(""),
	}

	// Initial state: 95% usage, of which 5% is garbage images.
	capacity := uint64(10 * 1024 * 1024 * 1024)
	available := capacity / 20 // 5% available, 95% usage
	imageFs := &statsapi.FsStats{
		AvailableBytes: ptr.To(available),
		CapacityBytes:  ptr.To(capacity),
	}
	mockStatsProvider.EXPECT().ImageFsStats(mock.Anything).Return(imageFs, imageFs, nil)
	// This image is unused and eligible for deletion.
	// Its size is less than the required amount to free.
	imageSize := int64(500 * 1024 * 1024) // 500 MiB
	fakeRuntime.ImageList = []container.Image{
		makeImage(0, imageSize),
	}

	err := manager.GarbageCollect(ctx, time.Now())
	require.Error(t, err)

	// Check that a warning event was sent
	expectedEvent := "Warning FreeDiskSpaceFailed Insufficient free disk space on the node's image filesystem" +
		" (95% of 10.0 GiB used). Failed to free sufficient space by deleting unused images (freed 524288000 bytes)." +
		" Investigate disk usage, as it could be used by active images, logs, volumes, or other data."
	select {
	case event := <-recorder.Events:
		assert.Equal(t, expectedEvent, event)
	default:
		t.Errorf("expected a 'FreeDiskSpaceFailed' event")
	}
	logritelog.Default().Printf("<<< Exiting TestGarbageCollectNotEnoughFreed(t=%v)", t)
}

func TestGarbageCollectImageNotOldEnough(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestGarbageCollectImageNotOldEnough(t=%v)", t)
	ctx := ktesting.Init(t)
	policy := ImageGCPolicy{
		HighThresholdPercent: 90,
		LowThresholdPercent:  80,
		MinAge:               time.Minute * 1,
	}
	fakeRuntime := &containertest.FakeRuntime{}
	mockStatsProvider := statstest.NewMockProvider(t)
	manager := &realImageGCManager{
		runtime:       fakeRuntime,
		policy:        policy,
		imageRecords:  make(map[string]*imageRecord),
		statsProvider: mockStatsProvider,
		recorder:      &record.FakeRecorder{},
	}

	fakeRuntime.ImageList = []container.Image{
		makeImage(0, 1024),
		makeImage(1, 2048),
	}
	// 1 image is in use, and another one is not old enough
	fakeRuntime.AllPodList = []*containertest.FakePod{
		{Pod: &container.Pod{
			Containers: []*container.Container{
				makeContainer(1),
			},
		}},
	}

	fakeClock := testingclock.NewFakeClock(time.Now())
	t.Log(fakeClock.Now())
	_, err := manager.detectImages(ctx, fakeClock.Now())
	require.NoError(t, err)
	require.Equal(t, 2, manager.imageRecordsLen())
	// no space freed since one image is in used, and another one is not old enough
	assert := assert.New(t)
	getImagesAndFreeSpace(ctx, t, assert, manager, fakeRuntime, 1024, 0, 2, fakeClock.Now())

	// move clock by minAge duration, then 1 image will be garbage collected
	fakeClock.Step(policy.MinAge)
	getImagesAndFreeSpace(ctx, t, assert, manager, fakeRuntime, 1024, 1024, 1, fakeClock.Now())
	logritelog.Default().Printf("<<< Exiting TestGarbageCollectImageNotOldEnough(t=%v)", t)
}

func getImagesAndFreeSpace(ctx context.Context, t *testing.T, assert *assert.Assertions, im *realImageGCManager, fakeRuntime *containertest.FakeRuntime, spaceToFree, expectedSpaceFreed int64, imagesLen int, freeTime time.Time) {
	logritelog.Default().Printf(">>> Entering getImagesAndFreeSpace(ctx=%v,t=%v,assert=%v,im=%v,fakeRuntime=%v,spaceToFree=%v,expectedSpaceFreed=%v,imagesLen=%v,freeTime=%v)", ctx, t, assert, im, fakeRuntime, spaceToFree, expectedSpaceFreed, imagesLen, freeTime)
	images, err := im.imagesInEvictionOrder(ctx, freeTime)
	require.NoError(t, err)
	_, spaceFreed, err := im.freeSpace(ctx, spaceToFree, freeTime, images)
	require.NoError(t, err)
	assert.EqualValues(expectedSpaceFreed, spaceFreed)
	assert.Len(fakeRuntime.ImageList, imagesLen)
	logritelog.Default().Printf("<<< Exiting getImagesAndFreeSpace(ctx=%v,t=%v,assert=%v,im=%v,fakeRuntime=%v,spaceToFree=%v,expectedSpaceFreed=%v,imagesLen=%v,freeTime=%v)", ctx, t, assert, im, fakeRuntime, spaceToFree, expectedSpaceFreed, imagesLen, freeTime)
}

func TestGarbageCollectImageTooOld(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestGarbageCollectImageTooOld(t=%v)", t)
	ctx := ktesting.Init(t)
	policy := ImageGCPolicy{
		HighThresholdPercent: 90,
		LowThresholdPercent:  80,
		MinAge:               0,
		MaxAge:               time.Minute * 1,
	}
	fakeRuntime := &containertest.FakeRuntime{}
	mockStatsProvider := statstest.NewMockProvider(t)
	manager := &realImageGCManager{
		runtime:       fakeRuntime,
		policy:        policy,
		imageRecords:  make(map[string]*imageRecord),
		statsProvider: mockStatsProvider,
		recorder:      &record.FakeRecorder{},
	}

	fakeRuntime.ImageList = []container.Image{
		makeImage(0, 1024),
		makeImage(1, 2048),
	}
	// 1 image is in use, and another one is not old enough
	fakeRuntime.AllPodList = []*containertest.FakePod{
		{Pod: &container.Pod{
			Containers: []*container.Container{
				makeContainer(1),
			},
		}},
	}

	fakeClock := testingclock.NewFakeClock(time.Now())
	t.Log(fakeClock.Now())
	images, err := manager.imagesInEvictionOrder(ctx, fakeClock.Now())
	require.NoError(t, err)
	require.Len(t, images, 1)
	// Simulate pod having just used this image, but having been GC'd
	images[0].lastUsed = fakeClock.Now()

	// First GC round should not GC remaining image, as it was used too recently.
	assert := assert.New(t)
	oldStartTime := fakeClock.Now()
	images, err = manager.freeOldImages(ctx, images, oldStartTime, oldStartTime)
	require.NoError(t, err)
	assert.Len(images, 1)
	assert.Len(fakeRuntime.ImageList, 2)

	// move clock by a millisecond past maxAge duration, then 1 image will be garbage collected
	fakeClock.Step(policy.MaxAge + 1)
	images, err = manager.freeOldImages(ctx, images, fakeClock.Now(), oldStartTime)
	require.NoError(t, err)
	assert.Empty(images)
	assert.Len(fakeRuntime.ImageList, 1)
	logritelog.Default().Printf("<<< Exiting TestGarbageCollectImageTooOld(t=%v)", t)
}

func TestGarbageCollectImageMaxAgeDisabled(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestGarbageCollectImageMaxAgeDisabled(t=%v)", t)
	ctx := ktesting.Init(t)
	policy := ImageGCPolicy{
		HighThresholdPercent: 90,
		LowThresholdPercent:  80,
		MinAge:               0,
		MaxAge:               0,
	}
	fakeRuntime := &containertest.FakeRuntime{}
	mockStatsProvider := statstest.NewMockProvider(t)
	manager := &realImageGCManager{
		runtime:       fakeRuntime,
		policy:        policy,
		imageRecords:  make(map[string]*imageRecord),
		statsProvider: mockStatsProvider,
		recorder:      &record.FakeRecorder{},
	}

	assert := assert.New(t)
	fakeRuntime.ImageList = []container.Image{
		makeImage(0, 1024),
		makeImage(1, 2048),
	}
	assert.Len(fakeRuntime.ImageList, 2)
	// 1 image is in use, and another one is not old enough
	fakeRuntime.AllPodList = []*containertest.FakePod{
		{Pod: &container.Pod{
			Containers: []*container.Container{
				makeContainer(1),
			},
		}},
	}

	fakeClock := testingclock.NewFakeClock(time.Now())
	t.Log(fakeClock.Now())
	images, err := manager.imagesInEvictionOrder(ctx, fakeClock.Now())
	require.NoError(t, err)
	require.Len(t, images, 1)
	assert.Len(fakeRuntime.ImageList, 2)

	oldStartTime := fakeClock.Now()

	// First GC round should not GC remaining image, as it was used too recently.
	images, err = manager.freeOldImages(ctx, images, oldStartTime, oldStartTime)
	require.NoError(t, err)
	assert.Len(images, 1)
	assert.Len(fakeRuntime.ImageList, 2)

	// Move clock by a lot, and the images should continue to not be garbage colleced
	// See https://stackoverflow.com/questions/25065055/what-is-the-maximum-time-time-in-go
	fakeClock.SetTime(time.Unix(1<<63-62135596801, 999999999))
	images, err = manager.freeOldImages(ctx, images, fakeClock.Now(), oldStartTime)
	require.NoError(t, err)
	ctx = klog.NewContext(ctx, klog.LoggerWithName(logger, controllerName))
	assert.Len(images, 1)
	assert.Len(fakeRuntime.ImageList, 2)
	logritelog.Default().Printf("<<< Exiting TestGarbageCollectImageMaxAgeDisabled(t=%v)", t)
}

func TestValidateImageGCPolicy(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestValidateImageGCPolicy(t=%v)", t)
	testCases := []struct {
		name          string
		imageGCPolicy ImageGCPolicy
		expectErr     string
	}{
		{
			name: "Test for LowThresholdPercent < HighThresholdPercent",
			imageGCPolicy: ImageGCPolicy{
				HighThresholdPercent: 2,
				LowThresholdPercent:  1,
			},
		},
		{
			name: "Test for HighThresholdPercent < 0,",
			imageGCPolicy: ImageGCPolicy{
				HighThresholdPercent: -1,
			},
			expectErr: "invalid HighThresholdPercent -1, must be in range [0-100]",
		},
		{
			name: "Test for HighThresholdPercent > 100",
			imageGCPolicy: ImageGCPolicy{
				HighThresholdPercent: 101,
			},
			expectErr: "invalid HighThresholdPercent 101, must be in range [0-100]",
		},
		{
			name: "Test for LowThresholdPercent < 0",
			imageGCPolicy: ImageGCPolicy{
				LowThresholdPercent: -1,
			},
			expectErr: "invalid LowThresholdPercent -1, must be in range [0-100]",
		},
		{
			name: "Test for LowThresholdPercent > 100",
			imageGCPolicy: ImageGCPolicy{
				LowThresholdPercent: 101,
			},
			expectErr: "invalid LowThresholdPercent 101, must be in range [0-100]",
		},
		{
			name: "Test for LowThresholdPercent > HighThresholdPercent",
			imageGCPolicy: ImageGCPolicy{
				HighThresholdPercent: 1,
				LowThresholdPercent:  2,
			},
			expectErr: "LowThresholdPercent 2 can not be higher than HighThresholdPercent 1",
		},
	}

	for _, tc := range testCases {
		if _, err := NewImageGCManager(nil, nil, nil, nil, nil, tc.imageGCPolicy, noopoteltrace.NewTracerProvider()); err != nil {
			if err.Error() != tc.expectErr {
				t.Errorf("[%s:]Expected err:%v, but got:%v", tc.name, tc.expectErr, err.Error())
			}
		}
	}
	logritelog.Default().Printf("<<< Exiting TestValidateImageGCPolicy(t=%v)", t)
}
