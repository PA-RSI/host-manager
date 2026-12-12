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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kdexv1alpha1 "kdex.dev/crds/api/v1alpha1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// The IPR reconcile writes the packages Job's ConfigMap and Secret. A 409 on
// either is ordinary concurrency: the reconcile requeues within a second, is
// not an error (an error grows the per-item backoff), and writes no status, so
// the IPR keeps the Ready it had (#327).
func TestReconcilePackages_ConflictOnOwnedObjectRequeuesAndKeepsStatus(t *testing.T) {
	ipr := harvestIPR()
	ipr.Spec.HostRef.Name = ipr.Name
	kdexv1alpha1.SetConditions(
		&ipr.Status.Conditions,
		kdexv1alpha1.ConditionStatuses{
			Degraded:    metav1.ConditionFalse,
			Progressing: metav1.ConditionFalse,
			Ready:       metav1.ConditionTrue,
		},
		kdexv1alpha1.ConditionReasonReconcileSuccess,
		"already built",
	)
	host := &kdexv1alpha1.KDexInternalHost{ObjectMeta: metav1.ObjectMeta{Name: ipr.Name, Namespace: ipr.Namespace}}

	statusWrites := 0
	c := fake.NewClientBuilder().
		WithScheme(harvestScheme(t)).
		WithObjects(ipr, host).
		WithStatusSubresource(&kdexv1alpha1.KDexInternalPackageReferences{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*corev1.ConfigMap); ok {
					return kerrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, obj.GetName(), errors.New("the object has been modified"))
				}
				return c.Create(ctx, obj, opts...)
			},
			SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				statusWrites++
				return c.SubResource(sub).Update(ctx, obj, opts...)
			},
		}).
		Build()
	r := &KDexInternalPackageReferencesReconciler{
		Client:              c,
		ControllerNamespace: ipr.Namespace,
		FocalHost:           ipr.Name,
		RequeueDelay:        15 * time.Second,
		Scheme:              c.Scheme(),
	}

	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ipr)})
	require.NoError(t, err, "a conflict is not a reconcile error")
	assert.Greater(t, res.RequeueAfter, time.Duration(0))
	assert.LessOrEqual(t, res.RequeueAfter, time.Second)
	assert.Zero(t, statusWrites, "a conflict keeps the status as it was")
}

// A conflict that persists escalates: the tenth in a row marks the IPR
// Degraded and is returned (#327).
func TestReconcilePackages_PersistentConflictEscalatesToDegraded(t *testing.T) {
	ipr := harvestIPR()
	ipr.Spec.HostRef.Name = ipr.Name
	host := &kdexv1alpha1.KDexInternalHost{ObjectMeta: metav1.ObjectMeta{Name: ipr.Name, Namespace: ipr.Namespace}}
	c := fake.NewClientBuilder().
		WithScheme(harvestScheme(t)).
		WithObjects(ipr, host).
		WithStatusSubresource(&kdexv1alpha1.KDexInternalPackageReferences{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*corev1.ConfigMap); ok {
					return kerrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, obj.GetName(), errors.New("the object has been modified"))
				}
				return c.Create(ctx, obj, opts...)
			},
		}).
		Build()
	r := &KDexInternalPackageReferencesReconciler{
		Client:              c,
		ControllerNamespace: ipr.Namespace,
		FocalHost:           ipr.Name,
		RequeueDelay:        15 * time.Second,
		Scheme:              c.Scheme(),
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ipr)}

	for i := 1; i < conflictEscalateCount; i++ {
		_, err := r.Reconcile(context.Background(), req)
		require.NoError(t, err, "conflict %d", i)
	}
	_, err := r.Reconcile(context.Background(), req)
	require.Error(t, err)
	var stored kdexv1alpha1.KDexInternalPackageReferences
	require.NoError(t, c.Get(context.Background(), req.NamespacedName, &stored))
	degraded := meta.FindStatusCondition(stored.Status.Conditions, string(kdexv1alpha1.ConditionTypeDegraded))
	require.NotNil(t, degraded)
	assert.Equal(t, metav1.ConditionTrue, degraded.Status)
	assert.Contains(t, degraded.Message, "10 consecutive conflicts")
}
