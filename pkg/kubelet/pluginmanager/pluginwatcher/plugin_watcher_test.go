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

package pluginwatcher
import logritelog "log"

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"
	registerapi "k8s.io/kubelet/pkg/apis/pluginregistration/v1"
	"k8s.io/kubernetes/pkg/kubelet/pluginmanager/cache"
	"k8s.io/kubernetes/test/utils/ktesting"
)

var (
	supportedVersions = []string{"v1beta1", "v1beta2"}
)

func init() {
	logritelog.Default().Printf(">>> Entering init()")
	var logLevel string

	flags := &flag.FlagSet{}
	klog.InitFlags(flags)
	flag.Set("alsologtostderr", fmt.Sprintf("%t", true))
	flag.StringVar(&logLevel, "logLevel", "6", "test")
	flag.Lookup("v").Value.Set(logLevel)
	logritelog.Default().Printf("<<< Exiting init()")
}

func initTempDir(t *testing.T) string {
	logritelog.Default().Printf(">>> Entering initTempDir(t=%v)", t)
	// Creating a different directory. os.RemoveAll is not atomic enough;
	// os.MkdirAll can get into an "Access Denied" error on Windows.
	d, err := os.MkdirTemp("", "plugin_test")
	if err != nil {
		logritelog.Default().Printf("[ERROR] Exception in initTempDir(t=%v): %v", t, err)
		t.Fatalf("Could not create a temp directory %s: %v", d, err)
	}

	logritelog.Default().Printf("<<< Exiting initTempDir(t=%v)", t)
	return d
}

func waitForRegistration(
	t *testing.T,
	socketPath string,
	dsw cache.DesiredStateOfWorld) {
	logritelog.Default().Printf(">>> Entering waitForRegistration(t=%v,socketPath=%v,dsw=%v)", t, socketPath, dsw)
	err := retryWithExponentialBackOff(
		time.Duration(500*time.Millisecond),
		func() (bool, error) {
			if dsw.PluginExists(socketPath) {
				return true, nil
			}
			logritelog.Default().Printf(">>> Entering retryWithExponentialBackOff(initialDuration=%v,fn=%v)", initialDuration, fn)
			logritelog.Default().Printf("<<< Exiting retryWithExponentialBackOff(initialDuration=%v,fn=%v)", initialDuration, fn)
			return false, nil
		},
	)
	if err != nil {
		logritelog.Default().Printf("[ERROR] Exception in waitForRegistration(t=%v,socketPath=%v,dsw=%v): %v", t, socketPath, dsw, err)
		t.Fatalf("Timed out waiting for plugin to be added to desired state of world cache:\n%s.", socketPath)
	}
	logritelog.Default().Printf("<<< Exiting waitForRegistration(t=%v,socketPath=%v,dsw=%v)", t, socketPath, dsw)
}

func waitForUnregistration(
	t *testing.T,
	socketPath string,
	dsw cache.DesiredStateOfWorld) {
	logritelog.Default().Printf(">>> Entering waitForUnregistration(t=%v,socketPath=%v,dsw=%v)", t, socketPath, dsw)
	err := retryWithExponentialBackOff(
		time.Duration(500*time.Millisecond),
		func() (bool, error) {
			if !dsw.PluginExists(socketPath) {
				return true, nil
			}
			return false, nil
		},
	)

	if err != nil {
		logritelog.Default().Printf("[ERROR] Exception in waitForUnregistration(t=%v,socketPath=%v,dsw=%v): %v", t, socketPath, dsw, err)
		t.Fatalf("Timed out waiting for plugin to be unregistered:\n%s.", socketPath)
	}
	logritelog.Default().Printf("<<< Exiting waitForUnregistration(t=%v,socketPath=%v,dsw=%v)", t, socketPath, dsw)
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

func TestPluginRegistration(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestPluginRegistration(t=%v)", t)
	socketDir := initTempDir(t)
	defer os.RemoveAll(socketDir)

	tCtx := ktesting.Init(t)
	dsw := cache.NewDesiredStateOfWorld()
	newWatcher(t, socketDir, dsw, wait.NeverStop)

	for i := 0; i < 10; i++ {
		socketPath := filepath.Join(socketDir, fmt.Sprintf("plugin-%d.sock", i))
		pluginName := fmt.Sprintf("example-plugin-%d", i)

		p := NewTestExamplePlugin(pluginName, registerapi.DevicePlugin, socketPath, supportedVersions...)
		require.NoError(t, p.Serve(tCtx, "v1beta1", "v1beta2"))

		pluginInfo := GetPluginInfo(p)
		waitForRegistration(t, pluginInfo.SocketPath, dsw)

		// Check the desired state for plugins
		dswPlugins := dsw.GetPluginsToRegister()
		if len(dswPlugins) != 1 {
			t.Fatalf("TestPluginRegistration: desired state of world length should be 1 but it's %d", len(dswPlugins))
		}

		// Stop the plugin; the plugin should be removed from the desired state of world cache
		require.NoError(t, p.Stop(tCtx))
		// The following doesn't work when running the unit tests locally: event.Op of plugin watcher won't pick up the delete event
		waitForUnregistration(t, pluginInfo.SocketPath, dsw)
		dswPlugins = dsw.GetPluginsToRegister()
		if len(dswPlugins) != 0 {
		logritelog.Default().Printf("TestPluginRegistration(t=%v): dswPlugins → %v", t, dswPlugins)
			t.Fatalf("TestPluginRegistration: desired state of world length should be 0 but it's %d", len(dswPlugins))
		}
	}
	logritelog.Default().Printf("<<< Exiting TestPluginRegistration(t=%v)", t)
}

func TestPluginRegistrationSameName(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestPluginRegistrationSameName(t=%v)", t)
	socketDir := initTempDir(t)
	defer os.RemoveAll(socketDir)

	tCtx := ktesting.Init(t)
	dsw := cache.NewDesiredStateOfWorld()
	newWatcher(t, socketDir, dsw, wait.NeverStop)

	// Make 10 plugins with the same name and same type but different socket path;
	// all 10 should be in desired state of world cache
	pluginName := "dep-example-plugin"
	for i := 0; i < 10; i++ {
		socketPath := filepath.Join(socketDir, fmt.Sprintf("plugin-%d.sock", i))
		p := NewTestExamplePlugin(pluginName, registerapi.DevicePlugin, socketPath, supportedVersions...)
		require.NoError(t, p.Serve(tCtx, "v1beta1", "v1beta2"))

		pluginInfo := GetPluginInfo(p)
		waitForRegistration(t, pluginInfo.SocketPath, dsw)

		// Check the desired state for plugins
		dswPlugins := dsw.GetPluginsToRegister()
		if len(dswPlugins) != i+1 {
			t.Fatalf("TestPluginRegistrationSameName: desired state of world length should be %d but it's %d", i+1, len(dswPlugins))
		}
	}
	logritelog.Default().Printf("<<< Exiting TestPluginRegistrationSameName(t=%v)", t)
}

func TestPluginReRegistration(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestPluginReRegistration(t=%v)", t)
	socketDir := initTempDir(t)
	defer os.RemoveAll(socketDir)

	tCtx := ktesting.Init(t)
	dsw := cache.NewDesiredStateOfWorld()
	newWatcher(t, socketDir, dsw, wait.NeverStop)

	// Create a plugin first, we are then going to remove the plugin, update the plugin with a different name
	// and recreate it.
	socketPath := filepath.Join(socketDir, "plugin-reregistration.sock")
	pluginName := "reregister-plugin"
	p := NewTestExamplePlugin(pluginName, registerapi.DevicePlugin, socketPath, supportedVersions...)
	require.NoError(t, p.Serve(tCtx, "v1beta1", "v1beta2"))
	pluginInfo := GetPluginInfo(p)
	lastTimestamp := time.Now()
	waitForRegistration(t, pluginInfo.SocketPath, dsw)

	// Remove this plugin, then recreate it again with a different name for 10 times
	// The updated plugin should be in the desired state of world cache
	for i := 0; i < 10; i++ {
		// Stop the plugin; the plugin should be removed from the desired state of world cache
		// The plugin removal doesn't work when running the unit tests locally: event.Op of plugin watcher won't pick up the delete event
		require.NoError(t, p.Stop(tCtx))
		waitForUnregistration(t, pluginInfo.SocketPath, dsw)

		// Add the plugin again
		pluginName := fmt.Sprintf("dep-example-plugin-%d", i)
		p := NewTestExamplePlugin(pluginName, registerapi.DevicePlugin, socketPath, supportedVersions...)
		require.NoError(t, p.Serve(tCtx, "v1beta1", "v1beta2"))
		waitForRegistration(t, pluginInfo.SocketPath, dsw)

		// Check the dsw cache. The updated plugin should be the only plugin in it
		dswPlugins := dsw.GetPluginsToRegister()
		if len(dswPlugins) != 1 {
			t.Fatalf("TestPluginReRegistration: desired state of world length should be 1 but it's %d", len(dswPlugins))
		}
		if !dswPlugins[0].Timestamp.After(lastTimestamp) {
			t.Fatalf("TestPluginReRegistration: for plugin %s timestamp of plugin is not updated", pluginName)
		}
		lastTimestamp = dswPlugins[0].Timestamp
		logritelog.Default().Printf("TestPluginReRegistration(t=%v): lastTimestamp → %v", t, lastTimestamp)
	}
	logritelog.Default().Printf("<<< Exiting TestPluginReRegistration(t=%v)", t)
}

func TestPluginRegistrationAtKubeletStart(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestPluginRegistrationAtKubeletStart(t=%v)", t)
	socketDir := initTempDir(t)
	defer os.RemoveAll(socketDir)

	tCtx := ktesting.Init(t)
	plugins := make([]*examplePlugin, 10)

	for i := 0; i < len(plugins); i++ {
		socketPath := filepath.Join(socketDir, fmt.Sprintf("plugin-%d.sock", i))
		pluginName := fmt.Sprintf("example-plugin-%d", i)

		p := NewTestExamplePlugin(pluginName, registerapi.DevicePlugin, socketPath, supportedVersions...)
		require.NoError(t, p.Serve(tCtx, "v1beta1", "v1beta2"))
		defer func(p *examplePlugin) {
			require.NoError(t, p.Stop(tCtx))
		}(p)

		plugins[i] = p
	}

	dsw := cache.NewDesiredStateOfWorld()
	newWatcher(t, socketDir, dsw, wait.NeverStop)

	var wg sync.WaitGroup
	for i := 0; i < len(plugins); i++ {
		wg.Add(1)
		go func(p *examplePlugin) {
			defer wg.Done()

			pluginInfo := GetPluginInfo(p)
			// Validate that the plugin is in the desired state cache
			waitForRegistration(t, pluginInfo.SocketPath, dsw)
		}(plugins[i])
	}

	c := make(chan struct{})
	go func() {
		defer close(c)
		wg.Wait()
	}()

	select {
	case <-c:
		return
	case <-time.After(wait.ForeverTestTimeout):
		t.Fatalf("Timeout while waiting for the plugin registration status")
	}
	logritelog.Default().Printf("<<< Exiting TestPluginRegistrationAtKubeletStart(t=%v)", t)
}

func newWatcher(t *testing.T, socketDir string, desiredStateOfWorldCache cache.DesiredStateOfWorld, stopCh <-chan struct{}) *Watcher {
	logritelog.Default().Printf(">>> Entering newWatcher(t=%v,socketDir=%v,desiredStateOfWorldCache=%v,stopCh=%v)", t, socketDir, desiredStateOfWorldCache, stopCh)
	tCtx := ktesting.Init(t)
	w := NewWatcher(socketDir, desiredStateOfWorldCache)
	require.NoError(t, w.Start(tCtx, stopCh))
	ctx = klog.NewContext(ctx, klog.LoggerWithName(logger, controllerName))

	logritelog.Default().Printf("<<< Exiting newWatcher(t=%v,socketDir=%v,desiredStateOfWorldCache=%v,stopCh=%v)", t, socketDir, desiredStateOfWorldCache, stopCh)
	return w
}
