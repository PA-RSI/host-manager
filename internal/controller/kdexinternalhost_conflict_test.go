/*
Copyright 2025.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package controller

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	kdexv1alpha1 "kdex.dev/crds/api/v1alpha1"
	"kdex.dev/crds/configuration"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	ctrl "sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kdex-tech/host-manager/internal"
	"github.com/kdex-tech/host-manager/internal/cache"
	"github.com/kdex-tech/host-manager/internal/host"
)

const (
	conflictHost      = "conflict"
	conflictNamespace = "conflict-ns"
)

// conflictBackendDeployment is the host's own backend Deployment, as an
// earlier reconcile left it: Available, and serving an image the host spec
// has since moved on from, so the next reconcile updates it.
func conflictBackendDeployment() *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      conflictHost + "-" + conflictHost,
			Namespace: conflictNamespace,
			Labels: map[string]string{
				"kdex.dev/type": internal.BACKEND,
				"kdex.dev/host": conflictHost,
			},
		},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "backend", Image: "example.test/old:1"}},
			}},
		},
		Status: appsv1.DeploymentStatus{
			Conditions: []appsv1.DeploymentCondition{{
				Type:   appsv1.DeploymentAvailable,
				Status: corev1.ConditionTrue,
			}},
		},
	}
}

// conflictInternalHost is a host that an earlier reconcile left Ready.
func conflictInternalHost() *kdexv1alpha1.KDexInternalHost {
	ih := &kdexv1alpha1.KDexInternalHost{
		ObjectMeta: metav1.ObjectMeta{Name: conflictHost, Namespace: conflictNamespace, Generation: 1},
		Spec: kdexv1alpha1.KDexInternalHostSpec{KDexHostSpec: kdexv1alpha1.KDexHostSpec{
			Backend: kdexv1alpha1.Backend{
				IngressPath: "/-/conflict",
				StaticImage: "example.test/static:2",
			},
			BrandName:    "KDex Tech",
			DevMode:      true,
			ModulePolicy: kdexv1alpha1.LooseModulePolicy,
			Organization: "KDex Tech Inc.",
			Routing:      kdexv1alpha1.Routing{Domains: []string{"conflict.example"}, Scheme: "http"},
		}},
	}
	ih.Status.ObservedGeneration = 1
	kdexv1alpha1.SetConditions(
		&ih.Status.Conditions,
		kdexv1alpha1.ConditionStatuses{
			Degraded:    metav1.ConditionFalse,
			Progressing: metav1.ConditionFalse,
			Ready:       metav1.ConditionTrue,
		},
		kdexv1alpha1.ConditionReasonReconcileSuccess,
		"Reconciliation successful",
	)
	return ih
}

func conflictScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := harvestScheme(t)
	require.NoError(t, appsv1.AddToScheme(s))
	require.NoError(t, networkingv1.AddToScheme(s))
	require.NoError(t, configuration.AddToScheme(s))
	return s
}

// byHostRef indexes an object by the host it names, as the manager's
// indexers do (see kdexinternalhost_indexers.go).
func byHostRef(o client.Object) []string {
	switch t := o.(type) {
	case *kdexv1alpha1.KDexInternalUtilityPage:
		return []string{t.Spec.HostRef.Name}
	case *kdexv1alpha1.KDexPage:
		return []string{t.Spec.HostRef.Name}
	case *kdexv1alpha1.KDexFunction:
		return []string{t.Spec.HostRef.Name}
	case *kdexv1alpha1.KDexRole:
		return []string{t.Spec.HostRef.Name}
	case *kdexv1alpha1.KDexRoleBinding:
		return []string{t.Spec.HostRef.Name}
	}
	return nil
}

// conflictReconciler drives the focal host's reconcile against a fake client
// whose Deployment updates fail with a 409 Conflict while *conflicts > 0, the
// way rsi-dev's packages Deployment update did on 2026-12-12 (#327).
func conflictReconciler(t *testing.T, conflicts *atomic.Int32, objs ...client.Object) (*KDexInternalHostReconciler, client.Client) {
	t.Helper()
	s := conflictScheme(t)
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(append([]client.Object{conflictInternalHost(), conflictBackendDeployment()}, objs...)...).
		WithStatusSubresource(&kdexv1alpha1.KDexInternalHost{}, &appsv1.Deployment{}).
		WithIndex(&kdexv1alpha1.KDexInternalUtilityPage{}, internal.HOST_INDEX_KEY, byHostRef).
		WithIndex(&kdexv1alpha1.KDexPage{}, internal.HOST_INDEX_KEY, byHostRef).
		WithIndex(&kdexv1alpha1.KDexFunction{}, internal.HOST_INDEX_KEY, byHostRef).
		WithIndex(&kdexv1alpha1.KDexRole{}, "spec.hostRef.name", byHostRef).
		WithIndex(&kdexv1alpha1.KDexRoleBinding{}, "spec.hostRef.name", byHostRef).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if _, ok := obj.(*appsv1.Deployment); ok && conflicts.Load() > 0 {
					conflicts.Add(-1)
					return kerrors.NewConflict(
						schema.GroupResource{Group: "apps", Resource: "deployments"}, obj.GetName(),
						errors.New("the object has been modified; please apply your changes to the latest version and try again"))
				}
				return c.Update(ctx, obj, opts...)
			},
		}).
		Build()
	cm, err := cache.NewCacheManager("", conflictHost, nil)
	require.NoError(t, err)
	return &KDexInternalHostReconciler{
		Client:              c,
		Configuration:       configuration.LoadConfiguration("/config.yaml", s),
		ControllerNamespace: conflictNamespace,
		FocalHost:           conflictHost,
		HostHandler:         host.NewHostHandler(c, conflictHost, conflictNamespace, logr.Discard(), cm),
		Port:                8090,
		RequeueDelay:        15 * time.Second,
		Scheme:              s,
		ServiceName:         conflictHost,
	}, c
}

func reconcileConflictHost(t *testing.T, r *KDexInternalHostReconciler) (ctrl.Result, error) {
	t.Helper()
	return r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: conflictHost, Namespace: conflictNamespace},
	})
}

func storedConflictHost(t *testing.T, c client.Client) *kdexv1alpha1.KDexInternalHost {
	t.Helper()
	var ih kdexv1alpha1.KDexInternalHost
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: conflictHost, Namespace: conflictNamespace}, &ih))
	return &ih
}

// assertStillReady checks that the host's stored status is the Ready one it
// had: no Degraded, no Ready=False, no Progressing flip.
func assertStillReady(t *testing.T, c client.Client) {
	t.Helper()
	ih := storedConflictHost(t, c)
	assert.True(t, meta.IsStatusConditionTrue(ih.Status.Conditions, string(kdexv1alpha1.ConditionTypeReady)), "Ready: %+v", ih.Status.Conditions)
	assert.False(t, meta.IsStatusConditionTrue(ih.Status.Conditions, string(kdexv1alpha1.ConditionTypeDegraded)), "Degraded: %+v", ih.Status.Conditions)
	assert.False(t, meta.IsStatusConditionTrue(ih.Status.Conditions, string(kdexv1alpha1.ConditionTypeProgressing)), "Progressing: %+v", ih.Status.Conditions)
}

// A 409 on an owned Deployment is ordinary concurrency: the update is
// retried against a fresh read and the host stays Ready (#327).
func TestInternalHostConflict_DeploymentConflictOnceIsRetried(t *testing.T) {
	var conflicts atomic.Int32
	conflicts.Store(1)
	r, c := conflictReconciler(t, &conflicts)

	_, err := reconcileConflictHost(t, r)
	require.NoError(t, err)
	assert.Zero(t, conflicts.Load(), "the conflicting update was attempted")
	assertStillReady(t, c)

	var dep appsv1.Deployment
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: conflictHost + "-" + conflictHost, Namespace: conflictNamespace}, &dep))
	assert.Equal(t, "example.test/static:2", dep.Spec.Template.Spec.Volumes[len(dep.Spec.Template.Spec.Volumes)-1].Image.Reference,
		"the retried update landed")
}

// When the conflict outlasts the in-place retries, the reconcile requeues
// within a second without an error (an error would grow controller-runtime's
// per-item backoff) and writes no Degraded: the host keeps the Ready status it
// had, and the next reconcile completes (#327).
func TestInternalHostConflict_PersistentConflictRequeuesFastAndKeepsReady(t *testing.T) {
	var conflicts atomic.Int32
	conflicts.Store(1000)
	r, c := conflictReconciler(t, &conflicts)

	res, err := reconcileConflictHost(t, r)
	require.NoError(t, err, "a conflict is not a reconcile error")
	assert.Greater(t, res.RequeueAfter, time.Duration(0), "a conflict requeues")
	assert.LessOrEqual(t, res.RequeueAfter, time.Second, "a conflict requeues within a second")
	assertStillReady(t, c)

	conflicts.Store(0)
	res, err = reconcileConflictHost(t, r)
	require.NoError(t, err)
	assert.Zero(t, res.RequeueAfter)
	assertStillReady(t, c)
}

// Any other error on an owned object is still a fault: Degraded, returned.
func TestInternalHostConflict_OtherErrorsStillDegrade(t *testing.T) {
	var conflicts atomic.Int32
	r, c := conflictReconciler(t, &conflicts)
	r.Client = failingDeploymentUpdates{Client: c}

	_, err := reconcileConflictHost(t, r)
	require.Error(t, err)
	ih := storedConflictHost(t, c)
	assert.True(t, meta.IsStatusConditionTrue(ih.Status.Conditions, string(kdexv1alpha1.ConditionTypeDegraded)), "%+v", ih.Status.Conditions)
}

type failingDeploymentUpdates struct{ client.Client }

func (f failingDeploymentUpdates) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if _, ok := obj.(*appsv1.Deployment); ok {
		return kerrors.NewInternalError(errors.New("etcd is unhappy"))
	}
	return f.Client.Update(ctx, obj, opts...)
}
