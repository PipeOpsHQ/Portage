/*
Copyright 2026 PipeOps and the Portage Authors.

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

package controller

// Regression tests for the Phase 5 cutover-drill findings
// (docs/portage-cutover-drill-report.md, bug 2) run against
// pks-staging <-> pks-sa1: a Policy with a stateless workload could never
// reach Succeeded via Cutover. The matching VolSync "paused destination"
// fix (bug 1) is covered in pkg/movers/volsync.

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	portagev1alpha1 "github.com/PipeOpsHQ/portage/api/v1alpha1"
	"github.com/PipeOpsHQ/portage/pkg/kubeexec"
)

// Bug 2 (severe/structural): runCutover only populated facts.Ready from
// inv.Stateful(), which explicitly excludes ClassStateless. A Policy
// containing a Deployment therefore saw facts.Ready[key] stay at the Go zero
// value forever, and WaitingReady never advanced no matter how long the
// Deployment had already been Available on dest. This mirrors the drill's
// actual tenant shape: one stateful Postgres plus one stateless Deployment.
func TestCutoverWithStatelessWorkloadReachesSucceeded(t *testing.T) {
	t.Parallel()
	scheme := newScheme(t)
	pol := &portagev1alpha1.Policy{
		ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ns"},
		Spec:       portagev1alpha1.PolicySpec{Selector: portagev1alpha1.TargetSelector{Namespaces: []string{"ns"}}},
	}
	act := &portagev1alpha1.Action{
		ObjectMeta: metav1.ObjectMeta{Name: "cut", Namespace: "ns"},
		Spec:       portagev1alpha1.ActionSpec{Type: portagev1alpha1.ActionCutover, PolicyRef: "p"},
		Status:     portagev1alpha1.ActionStatus{Phase: portagev1alpha1.ActionPhaseWaitingReady},
	}
	c := ctrlfake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&portagev1alpha1.Action{}, &portagev1alpha1.Policy{}).
		WithObjects(pol, act).Build()
	r := &ActionReconciler{
		Client: c,
		Scheme: scheme,
		Kube:   k8sfake.NewSimpleClientset(pgSTS(), pgPod(), statelessDep("web", 1)),
		Exec:   &kubeexec.Fake{Results: map[string]kubeexec.Result{"ns/pg-0": {Stdout: "accepting connections\n"}}},
		Now:    func() time.Time { return time.Date(2026, 8, 25, 0, 0, 0, 0, time.UTC) },
	}
	key := types.NamespacedName{Name: "cut", Namespace: "ns"}
	drain(t, r, key)
	got := getAction(t, r, key)
	if got.Status.Phase != portagev1alpha1.ActionPhaseSucceeded {
		t.Fatalf("BUG REPRODUCED (cutover bug 2): phase=%s message=%s workloads=%+v", got.Status.Phase, got.Status.Message, got.Status.Workloads)
	}
	foundStateless := false
	for _, w := range got.Status.Workloads {
		if w.Key == "ns/Deployment/web" {
			foundStateless = true
			if !w.Ready {
				t.Fatalf("stateless workload status not Ready: %+v", w)
			}
		}
	}
	if !foundStateless {
		t.Fatalf("stateless workload missing from status: %+v", got.Status.Workloads)
	}
}

// Bug 2, negative case: a still-not-ready stateless Deployment must keep the
// Action waiting, not falsely succeed.
func TestCutoverWithUnreadyStatelessWorkloadStaysWaiting(t *testing.T) {
	t.Parallel()
	scheme := newScheme(t)
	pol := &portagev1alpha1.Policy{
		ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ns"},
		Spec:       portagev1alpha1.PolicySpec{Selector: portagev1alpha1.TargetSelector{Namespaces: []string{"ns"}}},
	}
	act := &portagev1alpha1.Action{
		ObjectMeta: metav1.ObjectMeta{Name: "cut", Namespace: "ns"},
		Spec:       portagev1alpha1.ActionSpec{Type: portagev1alpha1.ActionCutover, PolicyRef: "p"},
		Status:     portagev1alpha1.ActionStatus{Phase: portagev1alpha1.ActionPhaseWaitingReady},
	}
	c := ctrlfake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&portagev1alpha1.Action{}, &portagev1alpha1.Policy{}).
		WithObjects(pol, act).Build()
	r := &ActionReconciler{
		Client: c,
		Scheme: scheme,
		Kube:   k8sfake.NewSimpleClientset(pgSTS(), pgPod(), statelessDep("web", 0)),
		Exec:   &kubeexec.Fake{},
		Now:    func() time.Time { return time.Date(2026, 8, 25, 0, 0, 0, 0, time.UTC) },
	}
	key := types.NamespacedName{Name: "cut", Namespace: "ns"}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	got := getAction(t, r, key)
	if got.Status.Phase != portagev1alpha1.ActionPhaseWaitingReady {
		t.Fatalf("phase=%s want WaitingReady (%s)", got.Status.Phase, got.Status.Message)
	}
}
