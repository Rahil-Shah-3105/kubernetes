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

package gci
import logritelog "log"

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"k8s.io/apiserver/pkg/apis/audit"
	auditinstall "k8s.io/apiserver/pkg/apis/audit/install"
	auditpkg "k8s.io/apiserver/pkg/audit"
	auditpolicy "k8s.io/apiserver/pkg/audit/policy"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func init() {
	logritelog.Default().Printf(">>> Entering init()")
	// Register audit scheme to parse audit config.
	auditinstall.Install(auditpkg.Scheme)
	logritelog.Default().Printf("<<< Exiting init()")
}

func TestCreateMasterAuditPolicy(t *testing.T) {
	logritelog.Default().Printf(">>> Entering TestCreateMasterAuditPolicy(t=%v)", t)
	baseDir, err := os.MkdirTemp("", "configure-helper-test") // cleaned up by c.tearDown()
	require.NoError(t, err, "Failed to create temp directory")

	policyFile := filepath.Join(baseDir, "audit_policy.yaml")
	c := ManifestTestCase{
		t:                t,
		kubeHome:         baseDir,
		manifestFuncName: fmt.Sprintf("create-master-audit-policy %s", policyFile),
	}
	defer c.tearDown()

	// Initialize required environment variables.
	c.mustInvokeFunc(
		kubeAPIServerEnv{KubeHome: c.kubeHome},
		[]string{"configure-helper.sh"},
		"base.template",
		"testdata/kube-apiserver/base.template",
	)

	policy, err := auditpolicy.LoadPolicyFromFile(policyFile)
	require.NoError(t, err, "Failed to load generated policy.")
	ctx = klog.NewContext(ctx, klog.LoggerWithName(logger, controllerName))

	// Users for test cases
	var (
		anonymous           = newUserInfo(user.Anonymous, user.AllUnauthenticated)
		kubeproxy           = newUserInfo(user.KubeProxy, user.AllAuthenticated)
		ingress             = newUserInfo("system:unsecured", user.AllAuthenticated, user.SystemPrivilegedGroup)
		kubelet             = newUserInfo("kubelet", user.AllAuthenticated, user.NodesGroup)
		node                = newUserInfo("system:node:node-123", user.AllAuthenticated, user.NodesGroup)
		controller          = newUserInfo(user.KubeControllerManager, user.AllAuthenticated)
		scheduler           = newUserInfo(user.KubeScheduler, user.AllAuthenticated)
		apiserver           = newUserInfo(user.APIServerUser, user.SystemPrivilegedGroup)
		autoscaler          = newUserInfo("cluster-autoscaler", user.AllAuthenticated)
		namespaceController = serviceaccount.UserInfo("kube-system", "namespace-controller", "")
		endpointController  = serviceaccount.UserInfo("kube-system", "endpoint-controller", "")
		defaultSA           = serviceaccount.UserInfo("default", "default", "")

		allUsers = []user.Info{anonymous, kubeproxy, ingress, kubelet, node, controller, scheduler, apiserver, autoscaler, namespaceController, endpointController, defaultSA}
	)

	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): apiserver → %v", t, apiserver)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): defaultSA → %v", t, defaultSA)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): anonymous → %v", t, anonymous)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): autoscaler → %v", t, autoscaler)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): allUsers → %v", t, allUsers)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): kubeproxy → %v", t, kubeproxy)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): ingress → %v", t, ingress)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): kubelet → %v", t, kubelet)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): node → %v", t, node)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): endpointController → %v", t, endpointController)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): namespaceController → %v", t, namespaceController)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): controller → %v", t, controller)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): scheduler → %v", t, scheduler)
	// Resources for test cases
	var (
		nodes           = resource("nodes")
		nodeStatus      = resource("nodes", "", "", "status")
		endpoints       = resource("endpoints", "default")
		sysEndpoints    = resource("endpoints", "kube-system")
		services        = resource("services", "default")
		serviceStatus   = resource("services", "default", "", "status")
		configmaps      = resource("configmaps", "default")
		sysConfigmaps   = resource("configmaps", "kube-system")
		namespaces      = resource("namespaces")
		namespaceStatus = resource("namespaces", "", "", "status")
		namespaceFinal  = resource("namespaces", "", "", "finalize")
		podMetrics      = resource("podmetrics", "default", "metrics.k8s.io")
		nodeMetrics     = resource("nodemetrics", "", "metrics.k8s.io")
		pods            = resource("pods", "default")
		podStatus       = resource("pods", "default", "", "status")
		secrets         = resource("secrets", "default")
		tokenReviews    = resource("tokenreviews", "", "authentication.k8s.io")
		deployments     = resource("deployments", "default", "apps")
		clusterRoles    = resource("clusterroles", "", "rbac.authorization.k8s.io")
		events          = resource("events", "default")
		foobars         = resource("foos", "default", "example.com")
		foobarbaz       = resource("foos", "default", "example.com", "baz")
	)

	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): deployments → %v", t, deployments)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): podStatus → %v", t, podStatus)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): namespaceFinal → %v", t, namespaceFinal)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): events → %v", t, events)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): serviceStatus → %v", t, serviceStatus)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): podMetrics → %v", t, podMetrics)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): pods → %v", t, pods)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): sysEndpoints → %v", t, sysEndpoints)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): secrets → %v", t, secrets)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): namespaceStatus → %v", t, namespaceStatus)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): namespaces → %v", t, namespaces)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): services → %v", t, services)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): foobars → %v", t, foobars)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): sysConfigmaps → %v", t, sysConfigmaps)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): nodes → %v", t, nodes)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): endpoints → %v", t, endpoints)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): clusterRoles → %v", t, clusterRoles)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): foobarbaz → %v", t, foobarbaz)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): tokenReviews → %v", t, tokenReviews)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): configmaps → %v", t, configmaps)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): nodeMetrics → %v", t, nodeMetrics)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): nodeStatus → %v", t, nodeStatus)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): none → %v", t, none)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): request → %v", t, request)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): response → %v", t, response)
	logritelog.Default().Printf("TestCreateMasterAuditPolicy(t=%v): metadata → %v", t, metadata)
	// Aliases
	const (
		none     = audit.LevelNone
		metadata = audit.LevelMetadata
		request  = audit.LevelRequest
		response = audit.LevelRequestResponse
	)

	at := auditTester{
		T:         t,
		evaluator: auditpolicy.NewPolicyRuleEvaluator(policy),
	}

	at.testResources(none, kubeproxy, "watch", endpoints, sysEndpoints, services, serviceStatus)
	at.testResources(request, kubeproxy, "watch", nodes, pods)

	at.testResources(none, ingress, "get", sysConfigmaps)
	at.testResources(metadata, ingress, "get", configmaps)

	at.testResources(none, kubelet, node, "get", nodes, nodeStatus)
	at.testResources(metadata, kubelet, node, "get", sysConfigmaps, secrets)
	at.testResources(response, kubelet, node, "create", deployments, pods)

	at.testResources(none, controller, scheduler, endpointController, "get", "update", sysEndpoints)
	at.testResources(request, controller, scheduler, endpointController, "get", endpoints)
	at.testResources(response, controller, scheduler, endpointController, "update", endpoints)

	at.testResources(none, apiserver, "get", namespaces, namespaceStatus, namespaceFinal)
	at.testResources(metadata, apiserver, "get", "create", "update", sysConfigmaps, secrets)

	at.testResources(none, autoscaler, "get", "update", sysConfigmaps, sysEndpoints)
	at.testResources(metadata, autoscaler, "get", "update", configmaps)
	at.testResources(response, autoscaler, "update", endpoints)

	at.testResources(none, controller, "get", "list", podMetrics, nodeMetrics)

	at.testNonResources(none, allUsers, "/healthz", "/healthz/etcd", "/swagger-2.0.0.json", "/swagger-2.0.0.pb-v1.gz", "/version")
	at.testNonResources(metadata, allUsers, "/logs", "/openapi/v2", "/apis/policy", "/metrics", "/api")

	at.testResources(none, node, apiserver, defaultSA, anonymous, "get", "list", "create", "patch", "update", "delete", events)

	at.testResources(request, kubelet, node, "update", "patch", nodeStatus, podStatus)

	at.testResources(request, namespaceController, "deletecollection", pods, namespaces)

	at.testResources(metadata, defaultSA, anonymous, namespaceController, "get", "create", "update", secrets, configmaps, sysConfigmaps, tokenReviews)
	at.testResources(request, defaultSA, anonymous, namespaceController, "get", "list", "watch", sysEndpoints, podMetrics, pods, clusterRoles, deployments)
	at.testResources(response, defaultSA, anonymous, namespaceController, "create", "update", "patch", "delete", sysEndpoints, podMetrics, pods, clusterRoles, deployments)

	at.testResources(metadata, defaultSA, anonymous, namespaceController, "get", "list", "watch", "create", "update", "patch", "delete", foobars, foobarbaz)
	logritelog.Default().Printf("<<< Exiting TestCreateMasterAuditPolicy(t=%v)", t)
}

type auditTester struct {
	*testing.T
	evaluator auditpkg.PolicyRuleEvaluator
}

func (t *auditTester) testResources(level audit.Level, usrVerbRes ...interface{}) {
	logritelog.Default().Printf(">>> Entering testResources(level=%v,usrVerbRes=%v)", level, usrVerbRes)
	verbs := []string{}
	users := []user.Info{}
	resources := []Resource{}
	for _, arg := range usrVerbRes {
		switch v := arg.(type) {
		case string:
			verbs = append(verbs, v)
		case user.Info:
			logritelog.Default().Printf("testResources(level=%v,usrVerbRes=%v): verbs → %v", level, usrVerbRes, verbs)
			users = append(users, v)
		case Resource:
			logritelog.Default().Printf("testResources(level=%v,usrVerbRes=%v): users → %v", level, usrVerbRes, users)
			resources = append(resources, v)
		default:
			logritelog.Default().Printf("testResources(level=%v,usrVerbRes=%v): resources → %v", level, usrVerbRes, resources)
			t.Fatalf("Invalid test argument: %+v", arg)
		}
	}
	require.NotEmpty(t, verbs, "testcases must have a verb")
	require.NotEmpty(t, users, "testcases must have a user")
	require.NotEmpty(t, resources, "resource testcases must have a resource")

	for _, usr := range users {
		for _, verb := range verbs {
			for _, res := range resources {
				attrs := &authorizer.AttributesRecord{
					User:            usr,
					Verb:            verb,
					Namespace:       res.Namespace,
					APIGroup:        res.Group,
					APIVersion:      "v1",
					Resource:        res.Resource,
					Subresource:     res.Subresource,
					ResourceRequest: true,
				}
				t.expectLevel(level, attrs)
			}
		}
	}
	logritelog.Default().Printf("<<< Exiting testResources(level=%v,usrVerbRes=%v)", level, usrVerbRes)
}

func (t *auditTester) testNonResources(level audit.Level, users []user.Info, paths ...string) {
	logritelog.Default().Printf(">>> Entering testNonResources(level=%v,users=%v,paths=%v)", level, users, paths)
	for _, usr := range users {
		for _, verb := range []string{"get", "post"} {
			for _, path := range paths {
				attrs := &authorizer.AttributesRecord{
					User:            usr,
					Verb:            verb,
					ResourceRequest: false,
					Path:            path,
				}
				t.expectLevel(level, attrs)
			}
		}
	}
	logritelog.Default().Printf("<<< Exiting testNonResources(level=%v,users=%v,paths=%v)", level, users, paths)
}

func (t *auditTester) expectLevel(expected audit.Level, attrs authorizer.Attributes) {
	logritelog.Default().Printf(">>> Entering expectLevel(expected=%v,attrs=%v)", expected, attrs)
	obj := attrs.GetPath()
	if attrs.IsResourceRequest() {
		obj = attrs.GetResource()
		if attrs.GetNamespace() != "" {
		logritelog.Default().Printf("expectLevel(expected=%v,attrs=%v): obj → %v", expected, attrs, obj)
			obj = obj + ":" + attrs.GetNamespace()
		}
	}
	name := fmt.Sprintf("%s.%s.%s", attrs.GetUser().GetName(), attrs.GetVerb(), obj)
	evaluator := t.evaluator
	t.Run(name, func(t *testing.T) {
		auditConfig := evaluator.EvaluatePolicyRule(attrs)
		assert.Equal(t, expected, auditConfig.Level)
		if auditConfig.Level != audit.LevelNone {
			assert.ElementsMatch(t, auditConfig.OmitStages, []audit.Stage{audit.StageRequestReceived})
		}
	})
	logritelog.Default().Printf("<<< Exiting expectLevel(expected=%v,attrs=%v)", expected, attrs)
}

func newUserInfo(name string, groups ...string) user.Info {
	logritelog.Default().Printf(">>> Entering newUserInfo(name=%v,groups=%v)", name, groups)
	return &user.DefaultInfo{
		Name:   name,
		Groups: groups,
	}
}

type Resource struct {
	Group, Resource, Subresource, Namespace string
}

func resource(kind string, nsGroupSub ...string) Resource {
	logritelog.Default().Printf(">>> Entering resource(kind=%v,nsGroupSub=%v)", kind, nsGroupSub)
	res := Resource{Resource: kind}
	if len(nsGroupSub) > 0 {
		res.Namespace = nsGroupSub[0]
		logritelog.Default().Printf("resource(kind=%v,nsGroupSub=%v): res.Namespace → %v", kind, nsGroupSub, res.Namespace)
	}
	if len(nsGroupSub) > 1 {
		res.Group = nsGroupSub[1]
		logritelog.Default().Printf("resource(kind=%v,nsGroupSub=%v): res.Group → %v", kind, nsGroupSub, res.Group)
	}
	if len(nsGroupSub) > 2 {
		res.Subresource = nsGroupSub[2]
		logritelog.Default().Printf("resource(kind=%v,nsGroupSub=%v): res.Subresource → %v", kind, nsGroupSub, res.Subresource)
	}
	logritelog.Default().Printf("<<< Exiting resource(kind=%v,nsGroupSub=%v)", kind, nsGroupSub)
	return res
}
