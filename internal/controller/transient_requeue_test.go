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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kdexv1alpha1 "kdex.dev/crds/api/v1alpha1"
)

func conflictErr() error {
	return kerrors.NewConflict(schema.GroupResource{Group: "batch", Resource: "cronjobs"}, "observer", errors.New("the object has been modified"))
}

// A conflict, wrapped or not, is a fast requeue that keeps the status; any
// other error is left to the caller (#327).
func TestTransientRequeue_OnConflict(t *testing.T) {
	var tr transientRequeue
	res, ok := tr.onConflict(fmt.Errorf("failed to update observation cronjob: %w", conflictErr()))
	require.True(t, ok)
	assert.True(t, tr.keepStatus)
	assert.Greater(t, res.RequeueAfter, time.Duration(0))
	assert.LessOrEqual(t, res.RequeueAfter, time.Second)

	var other transientRequeue
	_, ok = other.onConflict(kerrors.NewInternalError(errors.New("boom")))
	assert.False(t, ok)
	assert.False(t, other.keepStatus)
}

// The function controller's owned writes (deployer Job, observer CronJob)
// share the rule: a conflict keeps the status, anything else degrades.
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

	t.Run("other error", func(t *testing.T) {
		tr := &transientRequeue{}
		fn := &kdexv1alpha1.KDexFunction{}
		_, err := r.failOwnedWrite(handlerContext{ctx: context.Background(), function: fn, transient: tr}, errors.New("boom"))
		require.Error(t, err)
		assert.False(t, tr.keepStatus)
		assert.True(t, meta.IsStatusConditionTrue(fn.Status.Conditions, string(kdexv1alpha1.ConditionTypeDegraded)))
	})
}
