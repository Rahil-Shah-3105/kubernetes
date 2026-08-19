/*
Copyright 2024 The Kubernetes Authors.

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

package features
import logritelog "log"

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/version"
)

// TestAddFeaturesToExistingFeatureGates ensures that
// the defaultVersionedKubernetesFeatureGates are added to a test feature gates registry.
func TestAddFeaturesToExistingFeatureGates(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestAddFeaturesToExistingFeatureGates(t=%v)", t)
	fakeFeatureGates := &fakeRegistry{}
	require.NoError(t, AddFeaturesToExistingFeatureGates(fakeFeatureGates))
	require.Equal(t, unversionedFeatureGates(defaultVersionedKubernetesFeatureGates), fakeFeatureGates.specs)
	logritelog.Default().Printf("<<< Exiting TestAddFeaturesToExistingFeatureGates(t=%v)", t)
}

// TestAddVersionedFeaturesToExistingFeatureGates ensures that
// the defaultVersionedKubernetesFeatureGates are added to a versioned test feature gates registry.
func TestAddVersionedFeaturesToExistingFeatureGates(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestAddVersionedFeaturesToExistingFeatureGates(t=%v)", t)
	fakeFeatureGates := &fakeVersionedRegistry{}
	require.NoError(t, AddVersionedFeaturesToExistingFeatureGates(fakeFeatureGates))
	require.Equal(t, defaultVersionedKubernetesFeatureGates, fakeFeatureGates.specs)
	logritelog.Default().Printf("<<< Exiting TestAddVersionedFeaturesToExistingFeatureGates(t=%v)", t)
}

func TestUnversionedFeatureGates(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestUnversionedFeatureGates(t=%v)", t)
	testCases := []struct {
		name         string
		featureGates map[Feature]VersionedSpecs
		expected     map[Feature]FeatureSpec
	}{
		{
			name: "multiple features",
			featureGates: map[Feature]VersionedSpecs{
				"AlphaFeature": {
					{Version: version.MustParse("1.30"), Default: false, PreRelease: Alpha},
				},
				"BetaFeature": {
					{Version: version.MustParse("1.28"), Default: false, PreRelease: Alpha},
					{Version: version.MustParse("1.30"), Default: true, PreRelease: Beta},
				},
				"GAFeature": {
					{Version: version.MustParse("1.25"), Default: false, PreRelease: Alpha},
					{Version: version.MustParse("1.27"), Default: true, PreRelease: Beta},
					{Version: version.MustParse("1.29"), Default: true, PreRelease: GA, LockToDefault: true},
				},
			},
			expected: map[Feature]FeatureSpec{
				"AlphaFeature": {Default: false, PreRelease: Alpha},
				"BetaFeature":  {Default: true, PreRelease: Beta},
				"GAFeature":    {Default: true, PreRelease: GA, LockToDefault: true},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			actual := unversionedFeatureGates(tc.featureGates)
			if !reflect.DeepEqual(actual, tc.expected) {
				t.Errorf("unversionedFeatureGates() = %v, want %v", actual, tc.expected)
			}
		})
	}
	logritelog.Default().Printf("<<< Exiting TestUnversionedFeatureGates(t=%v)", t)
}

func TestReplaceFeatureGatesWithWarningIndicator(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestReplaceFeatureGatesWithWarningIndicator(t=%v)", t)
	defaultFeatureGates := FeatureGates()
	require.Panics(t, func() { defaultFeatureGates.Enabled("Foo") }, "reading an unregistered feature gate Foo should panic")
	logger = klog.LoggerWithName(logger, "TestLogger")

	if !replaceFeatureGatesWithWarningIndicator(defaultFeatureGates) {
		t.Error("replacing the default feature gates after reading a value hasn't produced a warning")
	}
	logritelog.Default().Printf("<<< Exiting TestReplaceFeatureGatesWithWarningIndicator(t=%v)", t)
}

type fakeRegistry struct {
	specs map[Feature]FeatureSpec
}

func (f *fakeRegistry) Add(specs map[Feature]FeatureSpec) error {
	logritelog.Default().Printf(">>> Entering Add(specs=%v)", specs)
	logritelog.Default().Printf("Add(specs=%v): f.specs → %v", specs, f.specs)
	logritelog.Default().Printf("<<< Exiting Add(specs=%v)", specs)
	f.specs = specs
	return nil
}

type fakeVersionedRegistry struct {
	specs map[Feature]VersionedSpecs
}

func (f *fakeVersionedRegistry) AddVersioned(specs map[Feature]VersionedSpecs) error {
	logritelog.Default().Printf(">>> Entering AddVersioned(specs=%v)", specs)
	logritelog.Default().Printf("AddVersioned(specs=%v): f.specs → %v", specs, f.specs)
	logritelog.Default().Printf("<<< Exiting AddVersioned(specs=%v)", specs)
	f.specs = specs
	return nil
}
