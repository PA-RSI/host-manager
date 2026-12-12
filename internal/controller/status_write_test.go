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
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	kdexv1alpha1 "kdex.dev/crds/api/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	ctrl "sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// frozenReads serves one object from a frozen snapshot, the way an informer
// cache serves an object before it has seen this process's own status
// write; every other read goes to the client.
type frozenReads struct {
	client.Client
	key  types.NamespacedName
	snap client.Object
}

func (f frozenReads) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if key == f.key && reflect.TypeOf(obj) == reflect.TypeOf(f.snap) {
		reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(f.snap.DeepCopyObject()).Elem())
		return nil
	}
	return f.Client.Get(ctx, key, obj, opts...)
}

// failingPageLists fails listing the host's pages: a non-conflict fault
// that marks the host Degraded and is returned.
type failingPageLists struct{ client.Client }

func (f failingPageLists) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*kdexv1alpha1.KDexPageList); ok {
		return kerrors.NewInternalError(errors.New("etcd is unhappy"))
	}
	return f.Client.List(ctx, list, opts...)
}

// The rule writeStatusIfChanged skips by (#327): a computed status equal to
// the observed one is written only when this process wrote a different one
// in the last ownStatusWriteRecent; a steady state writes nothing (#102).
func TestLastStatusWrites_Unchanged(t *testing.T) {
	status := func(ready metav1.ConditionStatus) *kdexv1alpha1.KDexObjectStatus {
		s := &kdexv1alpha1.KDexObjectStatus{}
		s.Conditions = []metav1.Condition{{Type: string(kdexv1alpha1.ConditionTypeReady), Status: ready, Reason: "R"}}
		return s
	}
	key := types.NamespacedName{Namespace: "ns", Name: "obj"}
	now := time.Now()
	ready, degraded := status(metav1.ConditionTrue), status(metav1.ConditionFalse)

	t.Run("nothing written: equal is unchanged", func(t *testing.T) {
		var w lastStatusWrites[kdexv1alpha1.KDexObjectStatus]
		ok, _ := w.unchanged(key, ready, ready, objectStatusEqual, now)
		assert.True(t, ok)
	})
	t.Run("a different status is never unchanged", func(t *testing.T) {
		var w lastStatusWrites[kdexv1alpha1.KDexObjectStatus]
		ok, _ := w.unchanged(key, degraded, ready, objectStatusEqual, now)
		assert.False(t, ok)
	})
	t.Run("steady state: computed is what was last written", func(t *testing.T) {
		var w lastStatusWrites[kdexv1alpha1.KDexObjectStatus]
		w.remember(key, ready.DeepCopy(), "7", now)
		ok, _ := w.unchanged(key, ready, ready, objectStatusEqual, now.Add(time.Second))
		assert.True(t, ok)
	})
	t.Run("a read older than our own different write is not trusted", func(t *testing.T) {
		var w lastStatusWrites[kdexv1alpha1.KDexObjectStatus]
		w.remember(key, degraded.DeepCopy(), "7", now)
		ok, last := w.unchanged(key, ready, ready, objectStatusEqual, now.Add(time.Second))
		assert.False(t, ok)
		require.NotNil(t, last)
		assert.Equal(t, "7", last.rv)
	})
	t.Run("our own write long ago: the read is trusted", func(t *testing.T) {
		var w lastStatusWrites[kdexv1alpha1.KDexObjectStatus]
		w.remember(key, degraded.DeepCopy(), "7", now)
		ok, _ := w.unchanged(key, ready, ready, objectStatusEqual, now.Add(ownStatusWriteRecent))
		assert.True(t, ok)
	})
	t.Run("old entries are pruned", func(t *testing.T) {
		var w lastStatusWrites[kdexv1alpha1.KDexObjectStatus]
		w.remember(key, degraded.DeepCopy(), "7", now)
		w.remember(types.NamespacedName{Namespace: "ns", Name: "other"}, ready.DeepCopy(), "8", now.Add(ownStatusWriteRecent))
		assert.Len(t, w.last, 1)
	})
}

// An error retry runs within ms, before the informer has delivered the
// Degraded the failing reconcile wrote. The retry succeeds and computes
// Ready, which equals the stale cached status; skipping the write as
// "unchanged" left the host Degraded in the API, and the event for the
// Degraded write is this process's own, so nothing woke the host again
// until the ~5 min resync (#327).
func TestInternalHostStaleCache_ErrorThenSuccessConverges(t *testing.T) {
	var conflicts atomic.Int32
	r, c := conflictReconciler(t, &conflicts)
	_, err := reconcileConflictHost(t, r) // settle Ready
	require.NoError(t, err)
	assertStillReady(t, c)
	snap := storedConflictHost(t, c) // Ready, as the cache holds it

	// Past the 1 s damping of the settling write.
	start := time.Now().Add(2 * time.Second)
	r.now = func() time.Time { return start }
	r.Client = failingPageLists{Client: c}
	_, err = reconcileConflictHost(t, r)
	require.Error(t, err)
	require.True(t, meta.IsStatusConditionTrue(storedConflictHost(t, c).Status.Conditions, string(kdexv1alpha1.ConditionTypeDegraded)))

	// The retry: the fault is gone, the cache still shows Ready.
	r.Client = frozenReads{Client: c, key: client.ObjectKeyFromObject(snap), snap: snap}
	res, err := reconcileConflictHost(t, r)
	require.NoError(t, err)
	if meta.IsStatusConditionTrue(storedConflictHost(t, c).Status.Conditions, string(kdexv1alpha1.ConditionTypeDegraded)) {
		require.Greater(t, res.RequeueAfter, time.Duration(0), "a write skipped on a stale read must requeue, not go silent")
	}

	// Past the 1 s damping, the cache still stale: the write carries the
	// stale resourceVersion, 409s and requeues fast.
	later := start.Add(3 * time.Second)
	r.now = func() time.Time { return later }
	res, err = reconcileConflictHost(t, r)
	require.NoError(t, err)
	if meta.IsStatusConditionTrue(storedConflictHost(t, c).Status.Conditions, string(kdexv1alpha1.ConditionTypeDegraded)) {
		require.Greater(t, res.RequeueAfter, time.Duration(0), "a write skipped on a stale read must requeue, not go silent")
	}

	// The cache catches up.
	r.Client = c
	_, err = reconcileConflictHost(t, r)
	require.NoError(t, err)
	assertStillReady(t, c)
}

// The same sequence on a KDexPage: an archetype read fails once (Degraded is
// written), and the retry, reading the page from a cache that has not seen
// that write, must not skip writing Ready.
func TestPageStaleCache_ErrorThenSuccessConverges(t *testing.T) {
	ctx := context.Background()
	const namespace = "default"
	var failArchetype atomic.Bool
	var statusUpdates int
	base := newPageStormClient(t, &statusUpdates, stormReadyArchetype(namespace), stormPage(namespace))
	c := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*kdexv1alpha1.KDexPageArchetype); ok && failArchetype.CompareAndSwap(true, false) {
				return kerrors.NewInternalError(errors.New("etcd is unhappy"))
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	})
	r := newPageStormReconciler(t, c)
	key := client.ObjectKey{Name: "storm-page", Namespace: namespace}
	req := ctrl.Request{NamespacedName: key}
	stored := func() *kdexv1alpha1.KDexPage {
		var p kdexv1alpha1.KDexPage
		require.NoError(t, c.Get(ctx, key, &p))
		return &p
	}

	_, err := r.Reconcile(ctx, req)
	require.NoError(t, err)
	require.True(t, meta_IsReadyTrue(stored()))
	snap := stored()

	failArchetype.Store(true)
	_, err = r.Reconcile(ctx, req)
	require.Error(t, err)
	require.True(t, meta.IsStatusConditionTrue(stored().Status.Conditions, string(kdexv1alpha1.ConditionTypeDegraded)))

	r.Client = frozenReads{Client: c, key: key, snap: snap}
	res, err := r.Reconcile(ctx, req)
	require.NoError(t, err)
	if !meta_IsReadyTrue(stored()) {
		require.Greater(t, res.RequeueAfter, time.Duration(0), "a write skipped on a stale read must requeue, not go silent")
		r.Client = c
		_, err = r.Reconcile(ctx, req)
		require.NoError(t, err)
	}
	assert.True(t, meta_IsReadyTrue(stored()), "stored page: %+v", stored().Status.Conditions)
	assert.False(t, meta.IsStatusConditionTrue(stored().Status.Conditions, string(kdexv1alpha1.ConditionTypeDegraded)))
}
