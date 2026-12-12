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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kdexv1alpha1 "kdex.dev/crds/api/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kdex-tech/host-manager/internal/page"
)

func readyClusterLibrary(name, version string) *kdexv1alpha1.KDexClusterScriptLibrary {
	return &kdexv1alpha1.KDexClusterScriptLibrary{
		ObjectMeta: metav1.ObjectMeta{Name: name, Generation: 1},
		Spec: kdexv1alpha1.KDexScriptLibrarySpec{
			PackageReference: &kdexv1alpha1.PackageReference{Name: "@kdex-tech/ui", Version: version},
		},
		Status: kdexv1alpha1.KDexObjectStatus{Conditions: []metav1.Condition{{
			Type: string(kdexv1alpha1.ConditionTypeReady), Status: metav1.ConditionTrue, Reason: "ReconcileSuccess",
		}}},
	}
}

// On rsi-dev every page reached kdex-default-script-library through its
// archetype, and the page controller watched only a page's own
// scriptLibraryRef, so moving the library to a new version re-rendered no
// page: the host saw the old version on every page until something else
// woke them. A change to a cluster script library now re-renders the pages
// that reach it through their archetype, and only those (#327).
func TestPageScriptLibraryWatch_ReachedThroughArchetypeRerenders(t *testing.T) {
	ctx := context.Background()
	const namespace = "default"

	library := readyClusterLibrary("kdex-default-script-library", "1.2.18")
	unrelated := readyClusterLibrary("unrelated", "9.9.9")
	archetype := stormReadyArchetype(namespace)
	archetype.Spec.ScriptLibraryRef = &kdexv1alpha1.KDexObjectReference{Kind: "KDexClusterScriptLibrary", Name: library.Name}

	var statusUpdates int
	c := newPageStormClient(t, &statusUpdates, library, unrelated, archetype, stormPage(namespace))
	r := newPageStormReconciler(t, c)
	key := client.ObjectKey{Name: "storm-page", Namespace: namespace}
	_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
	require.NoError(t, err)
	handler, ok := r.HostHandler.Pages.Get("storm-page")
	require.True(t, ok)
	require.Equal(t, []kdexv1alpha1.PackageReference{{Name: "@kdex-tech/ui", Version: "1.2.18"}}, handler.PackageReferences)
	assert.Equal(t, []kdexv1alpha1.KDexObjectReference{{Kind: "KDexClusterScriptLibrary", Name: library.Name}},
		handler.PackageSources[page.PackageKey(handler.PackageReferences[0])], "the page records which object declared its package")

	// The library moves to 1.4.0.
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(library), library))
	library.Spec.PackageReference.Version = "1.4.0"
	require.NoError(t, c.Update(ctx, library))

	reqs := r.pagesReachingScriptLibrary(ctx, library)
	assert.Equal(t, []reconcile.Request{{NamespacedName: key}}, reqs)
	assert.Empty(t, r.pagesReachingScriptLibrary(ctx, unrelated), "a library no page reaches wakes no page")

	for _, req := range reqs {
		_, err := r.Reconcile(ctx, req)
		require.NoError(t, err)
	}
	handler, _ = r.HostHandler.Pages.Get("storm-page")
	assert.Equal(t, []kdexv1alpha1.PackageReference{{Name: "@kdex-tech/ui", Version: "1.4.0"}}, handler.PackageReferences,
		"the page re-rendered at the library's new version")
}

// Utility pages map the same way, through the handler the host keeps per
// utility page type (#327).
func TestUtilityPageScriptLibraryWatch_MapsReachingUtilityPages(t *testing.T) {
	library := readyClusterLibrary("kdex-default-script-library", "1.4.0")
	c := newPageStormClient(t, new(int))
	pr := newPageStormReconciler(t, c)
	r := &KDexInternalUtilityPageReconciler{Client: c, ControllerNamespace: "default", HostHandler: pr.HostHandler}

	h := page.PageHandler{
		Name:            "kdex-error",
		UtilityPage:     &kdexv1alpha1.KDexUtilityPageSpec{Type: kdexv1alpha1.ErrorUtilityPageType},
		ScriptLibraries: []kdexv1alpha1.KDexObjectReference{sourceOf(library)},
	}
	r.HostHandler.AddOrUpdateUtilityPage(h)

	assert.Equal(t, []reconcile.Request{{NamespacedName: client.ObjectKey{Namespace: "default", Name: "kdex-error"}}},
		r.utilityPagesReachingScriptLibrary(context.Background(), library))
	assert.Empty(t, r.utilityPagesReachingScriptLibrary(context.Background(), readyClusterLibrary("unrelated", "1.0.0")))
}
