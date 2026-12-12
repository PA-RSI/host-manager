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
	"fmt"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	kdexv1alpha1 "kdex.dev/crds/api/v1alpha1"
)

func conflictErr() error {
	return kerrors.NewConflict(schema.GroupResource{Group: "batch", Resource: "cronjobs"}, "observer", errors.New("the object has been modified"))
}

// A conflict, wrapped or not, is a fast requeue that keeps the status; any
// other error is left to the caller (#327).
func TestTransientRequeue_OnConflict(t *testing.T) {
	var tr transientRequeue
	res, ok, err := tr.onConflict(fmt.Errorf("failed to update observation cronjob: %w", conflictErr()))
	require.True(t, ok)
	require.NoError(t, err)
	assert.True(t, tr.keepStatus)
	assert.Greater(t, res.RequeueAfter, time.Duration(0))
	assert.LessOrEqual(t, res.RequeueAfter, time.Second)

	var other transientRequeue
	boom := kerrors.NewInternalError(errors.New("boom"))
	_, ok, err = other.onConflict(boom)
	assert.False(t, ok)
	assert.Equal(t, boom, err)
	assert.False(t, other.keepStatus)
}

// Consecutive conflicts escalate at conflictEscalateCount, or after
// conflictEscalateAfter; a successful reconcile ends the streak, a failed
// one does not (#327).
func TestConflictStreaks(t *testing.T) {
	key := types.NamespacedName{Namespace: "ns", Name: "fn"}
	now := time.Now()

	t.Run("count", func(t *testing.T) {
		var s conflictStreaks
		for i := 1; i < conflictEscalateCount; i++ {
			_, ok, err := s.transient(logr.Discard(), "KDexFunction", key, now).onConflict(conflictErr())
			require.True(t, ok, "conflict %d", i)
			require.NoError(t, err)
		}
		tr := s.transient(logr.Discard(), "KDexFunction", key, now)
		_, ok, err := tr.onConflict(conflictErr())
		assert.False(t, ok)
		assert.False(t, tr.keepStatus)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "KDexFunction ns/fn: 10 consecutive conflicts")
	})
	t.Run("time", func(t *testing.T) {
		var s conflictStreaks
		_, ok, _ := s.transient(logr.Discard(), "KDexFunction", key, now).onConflict(conflictErr())
		require.True(t, ok)
		_, ok, err := s.transient(logr.Discard(), "KDexFunction", key, now.Add(conflictEscalateAfter)).onConflict(conflictErr())
		assert.False(t, ok)
		assert.Error(t, err)
	})
	t.Run("success resets, failure does not", func(t *testing.T) {
		var s conflictStreaks
		for i := 1; i < conflictEscalateCount; i++ {
			s.transient(logr.Discard(), "KDexFunction", key, now).onConflict(conflictErr()) //nolint:errcheck
		}
		s.transient(logr.Discard(), "KDexFunction", key, now).settle(errors.New("a fault"))
		_, ok, _ := s.transient(logr.Discard(), "KDexFunction", key, now).onConflict(conflictErr())
		assert.False(t, ok, "a failed reconcile does not end the streak")

		s.transient(logr.Discard(), "KDexFunction", key, now).settle(nil)
		_, ok, _ = s.transient(logr.Discard(), "KDexFunction", key, now).onConflict(conflictErr())
		assert.True(t, ok, "a successful reconcile ends the streak")
	})
	t.Run("a reconcile that conflicted is not a success", func(t *testing.T) {
		var s conflictStreaks
		tr := s.transient(logr.Discard(), "KDexFunction", key, now)
		tr.onConflict(conflictErr()) //nolint:errcheck
		tr.settle(nil)
		assert.Equal(t, 1, s.streaks[key].n)
	})
}

// The function controller's owned writes (deployer Job, observer CronJob)
// share the rule: a conflict keeps the status, anything else degrades, and
// persistent conflicts degrade too.
func TestFunctionFailOwnedWrite(t *testing.T) {
	r := &KDexFunctionReconciler{}

	t.Run("conflict", func(t *testing.T) {
		tr := &transientRequeue{}
		fn := &kdexv1alpha1.KDexFunction{}
		res, err := r.failOwnedWrite(handlerContext{ctx: context.Background(), function: fn, transient: tr}, conflictErr())
		require.NoError(t, err)
		assert.LessOrEqual(t, res.RequeueAfter, time.Second)
		assert.True(t, tr.keepStatus)
		assert.Empty(t, fn.Status.Conditions, "the status is left as read")
	})

	t.Run("persistent conflict", func(t *testing.T) {
		key := types.NamespacedName{Namespace: "ns", Name: "fn"}
		var err error
		fn := &kdexv1alpha1.KDexFunction{}
		for i := 0; i < conflictEscalateCount; i++ {
			tr := r.conflicts.transient(logr.Discard(), "KDexFunction", key, time.Now())
			_, err = r.failOwnedWrite(handlerContext{ctx: context.Background(), function: fn, transient: tr}, conflictErr())
		}
		require.Error(t, err)
		assert.True(t, meta.IsStatusConditionTrue(fn.Status.Conditions, string(kdexv1alpha1.ConditionTypeDegraded)))
	})

	t.Run("other error", func(t *testing.T) {
		tr := &transientRequeue{}
		fn := &kdexv1alpha1.KDexFunction{}
		_, err := r.failOwnedWrite(handlerContext{ctx: context.Background(), function: fn, transient: tr}, errors.New("boom"))
		require.Error(t, err)
		assert.False(t, tr.keepStatus)
		assert.True(t, meta.IsStatusConditionTrue(fn.Status.Conditions, string(kdexv1alpha1.ConditionTypeDegraded)))
	})
}
