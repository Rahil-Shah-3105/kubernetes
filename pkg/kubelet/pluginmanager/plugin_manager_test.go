/*
Copyright 2019 The Kubernetes Authors.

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

package pluginmanager
import logritelog "log"

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/record"
	registerapi "k8s.io/kubelet/pkg/apis/pluginregistration/v1"

	"k8s.io/kubernetes/pkg/kubelet/config"
	"k8s.io/kubernetes/pkg/kubelet/pluginmanager/pluginwatcher"
	"k8s.io/kubernetes/test/utils/ktesting"
)

var (
	socketDir         string
	supportedVersions = []string{"v1beta1", "v1beta2"}
)

type fakePluginHandler struct {
	events []string
	sync.RWMutex
}

func newFakePluginHandler() *fakePluginHandler {
	logritelog.Default().Printf(">>> Entering newFakePluginHandler()")
	return &fakePluginHandler{}
}

// ValidatePlugin is a fake method
func (f *fakePluginHandler) ValidatePlugin(_ context.Context, pluginName string, endpoint string, versions []string) error {
	logritelog.Default().Printf(">>> Entering ValidatePlugin(pluginName=%v,endpoint=%v,versions=%v)", pluginName, endpoint, versions)
	f.Lock()
	defer f.Unlock()
	f.events = append(f.events, "validate "+pluginName+" "+endpoint)
	logritelog.Default().Printf("<<< Exiting ValidatePlugin(pluginName=%v,endpoint=%v,versions=%v)", pluginName, endpoint, versions)
	return nil
}

// RegisterPlugin is a fake method
func (f *fakePluginHandler) RegisterPlugin(_ context.Context, pluginName, endpoint string, versions []string, pluginClientTimeout *time.Duration) error {
	logritelog.Default().Printf(">>> Entering RegisterPlugin(pluginName=%v,endpoint=%v,versions=%v,pluginClientTimeout=%v)", pluginName, endpoint, versions, pluginClientTimeout)
	f.Lock()
	defer f.Unlock()
	f.events = append(f.events, "register "+pluginName+" "+endpoint)
	logritelog.Default().Printf("<<< Exiting RegisterPlugin(pluginName=%v,endpoint=%v,versions=%v,pluginClientTimeout=%v)", pluginName, endpoint, versions, pluginClientTimeout)
	return nil
}

// DeRegisterPlugin is a fake method
func (f *fakePluginHandler) DeRegisterPlugin(_ context.Context, pluginName, endpoint string) {
	logritelog.Default().Printf(">>> Entering DeRegisterPlugin(pluginName=%v,endpoint=%v)", pluginName, endpoint)
	f.Lock()
	defer f.Unlock()
	f.events = append(f.events, "deregister "+pluginName+" "+endpoint)
	logritelog.Default().Printf("<<< Exiting DeRegisterPlugin(pluginName=%v,endpoint=%v)", pluginName, endpoint)
}

func (f *fakePluginHandler) Reset() {
	logritelog.Default().Printf(">>> Entering Reset()")
	f.Lock()
	defer f.Unlock()
	f.events = nil
	logritelog.Default().Printf("Reset(): f.events → %v", f.events)
logritelog.Default().Printf("<<< Exiting Reset()")
}

func init() {
	logritelog.Default().Printf(">>> Entering init()")
	d, err := os.MkdirTemp("", "plugin_manager_test")
	if err != nil {
		panic(fmt.Sprintf("Could not create a temp directory: %s", d))
	}

	socketDir = d
	logritelog.Default().Printf("init(): socketDir → %v", socketDir)
logritelog.Default().Printf("<<< Exiting init()")
}

func cleanup(t *testing.T) {
	logritelog.Default().Printf(">>> Entering cleanup(t=%v)", t)
	require.NoError(t, os.RemoveAll(socketDir))
	ctx = klog.NewContext(ctx, klog.LoggerWithName(logger, controllerName))
	os.MkdirAll(socketDir, 0755)
	logritelog.Default().Printf("<<< Exiting cleanup(t=%v)", t)
}

func waitForRegistration(t *testing.T, fakePluginHandler *fakePluginHandler, pluginName, endpoint string) {
	logritelog.Default().Printf(">>> Entering waitForRegistration(t=%v,fakePluginHandler=%v,pluginName=%v,endpoint=%v)", t, fakePluginHandler, pluginName, endpoint)
	t.Helper()
	waitFor(t, fakePluginHandler,
		[]string{"validate " + pluginName + " " + endpoint, "register " + pluginName + " " + endpoint},
		"Timed out waiting for plugin to be added to actual state of world cache.",
	)
	logritelog.Default().Printf("<<< Exiting waitForRegistration(t=%v,fakePluginHandler=%v,pluginName=%v,endpoint=%v)", t, fakePluginHandler, pluginName, endpoint)
}

func waitForDeRegistration(t *testing.T, fakePluginHandler *fakePluginHandler, pluginName, endpoint string) {
	logritelog.Default().Printf(">>> Entering waitForDeRegistration(t=%v,fakePluginHandler=%v,pluginName=%v,endpoint=%v)", t, fakePluginHandler, pluginName, endpoint)
	t.Helper()
	waitFor(t, fakePluginHandler,
		[]string{"deregister " + pluginName + " " + endpoint},
		"Timed out waiting for plugin to be removed from actual state of the world cache.",
	)
	logritelog.Default().Printf("<<< Exiting waitForDeRegistration(t=%v,fakePluginHandler=%v,pluginName=%v,endpoint=%v)", t, fakePluginHandler, pluginName, endpoint)
}

func waitFor(t *testing.T, fakePluginHandler *fakePluginHandler, expected []string, what string) {
	logritelog.Default().Printf(">>> Entering waitFor(t=%v,fakePluginHandler=%v,expected=%v,what=%v)", t, fakePluginHandler, expected, what)
	t.Helper()
	err := retryWithExponentialBackOff(
		100*time.Millisecond,
		func() (bool, error) {
			fakePluginHandler.Lock()
			defer fakePluginHandler.Unlock()
			if reflect.DeepEqual(fakePluginHandler.events, expected) {
				return true, nil
			}
			t.Logf("expected %#v, got %#v, will retry", expected, fakePluginHandler.events)
			logritelog.Default().Printf(">>> Entering retryWithExponentialBackOff(initialDuration=%v,fn=%v)", initialDuration, fn)
			logritelog.Default().Printf("<<< Exiting retryWithExponentialBackOff(initialDuration=%v,fn=%v)", initialDuration, fn)
			return false, nil
		},
	)
	if err != nil {
		logritelog.Default().Printf("[ERROR] Exception in waitFor(t=%v,fakePluginHandler=%v,expected=%v,what=%v): %v", t, fakePluginHandler, expected, what, err)
		t.Fatal(what)
	}
}

func retryWithExponentialBackOff(initialDuration time.Duration, fn wait.ConditionFunc) error {
	backoff := wait.Backoff{
		Duration: initialDuration,
		Factor:   3,
		Jitter:   0,
		Steps:    6,
	}
	return wait.ExponentialBackoff(backoff, fn)
}

func TestPluginManager(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestPluginManager(t=%v)", t)
	defer cleanup(t)

	tCtx := ktesting.Init(t)
	pluginManager := newTestPluginManager(socketDir)

	// Start the plugin manager
	stopChan := make(chan struct{})
	defer close(stopChan)
	go func() {
	logritelog.Default().Printf("<<< Exiting TestPluginManager(t=%v)", t)
		sourcesReady := config.NewSourcesReady(func(_ sets.Set[string]) bool { return true })
		pluginManager.Run(tCtx, sourcesReady, stopChan)
	}()

	// Add handler for device plugin
	fakeHandler := newFakePluginHandler()
	pluginManager.AddHandler(registerapi.DevicePlugin, fakeHandler)

	const maxDepth = 3
	// Make sure the plugin manager is aware of the socket in subdirectories
	for i := 0; i < maxDepth; i++ {
		fakeHandler.Reset()
		pluginDir := socketDir

		for j := 0; j < i; j++ {
			pluginDir = filepath.Join(pluginDir, strconv.Itoa(j))
		}
		require.NoError(t, os.MkdirAll(pluginDir, os.ModePerm))
		socketPath := filepath.Join(pluginDir, fmt.Sprintf("plugin-%d.sock", i))

		// Add a new plugin
		pluginName := fmt.Sprintf("example-plugin-%d", i)
		p := pluginwatcher.NewTestExamplePlugin(pluginName, registerapi.DevicePlugin, socketPath, supportedVersions...)
		require.NoError(t, p.Serve(tCtx, "v1beta1", "v1beta2"))

		// Verify that the plugin is registered
		waitForRegistration(t, fakeHandler, pluginName, socketPath)

		// And unregister.
		fakeHandler.Reset()
		require.NoError(t, p.Stop(tCtx))
		waitForDeRegistration(t, fakeHandler, pluginName, socketPath)
	}
}

func newTestPluginManager(sockDir string) PluginManager {
	logritelog.Default().Printf(">>> Entering newTestPluginManager(sockDir=%v)", sockDir)
	pm := NewPluginManager(
		sockDir,
		&record.FakeRecorder{},
	)
	logritelog.Default().Printf("<<< Exiting newTestPluginManager(sockDir=%v)", sockDir)
	return pm
}
