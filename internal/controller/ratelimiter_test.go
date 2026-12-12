/*
Copyright 2025.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package controller

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// controller-runtime's default per-item backoff is 5 ms x 2^n capped at
// 1000 s, and only a success resets it. On rsi-dev 42 transient failures in a
// second pushed the host's next retry minutes out (#327). The host
// controllers' limiter caps it: at maxReconcileBackoff for the controllers a
// serving host waits on, at maxExternalReconcileBackoff for those that hit
// registries and Jobs.
func TestHostControllerOptions_BackoffIsCapped(t *testing.T) {
	for name, limit := range map[string]time.Duration{
		"serving":  maxReconcileBackoff,
		"external": maxExternalReconcileBackoff,
	} {
		t.Run(name, func(t *testing.T) {
			opts := hostControllerOptions("kdexinternalhost", nil, limit)
			require.NotNil(t, opts.RateLimiter)
			require.NotNil(t, opts.LogConstructor)

			req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "dev", Name: "rsi-dev"}}
			var last time.Duration
			for range 30 {
				last = opts.RateLimiter.When(req)
			}
			assert.Equal(t, limit, last, "30 failures reach the cap")

			opts.RateLimiter.Forget(req)
			assert.LessOrEqual(t, opts.RateLimiter.When(req), 10*time.Millisecond, "a success resets the backoff")
		})
	}
	assert.Equal(t, 60*time.Second, maxReconcileBackoff)
	assert.Equal(t, 5*time.Minute, maxExternalReconcileBackoff)
}

// Each controller gets its own limiter: one controller's failures must not
// back off another's items.
func TestHostControllerOptions_LimiterPerController(t *testing.T) {
	a := hostControllerOptions("a", nil, maxReconcileBackoff)
	b := hostControllerOptions("b", nil, maxReconcileBackoff)
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "dev", Name: "rsi-dev"}}
	for range 10 {
		a.RateLimiter.When(req)
	}
	assert.LessOrEqual(t, b.RateLimiter.When(req), 10*time.Millisecond)
}
