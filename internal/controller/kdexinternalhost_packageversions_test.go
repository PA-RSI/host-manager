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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	kdexv1alpha1 "kdex.dev/crds/api/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kdex-tech/host-manager/internal/page"
)

func pkgRef(name, version string) kdexv1alpha1.PackageReference {
	return kdexv1alpha1.PackageReference{Name: name, Version: version}
}

// settlePackageVersions decides a package referenced at several versions by
// which of them a live source (script library or app) still declares.
func TestSettlePackageVersions(t *testing.T) {
	live := map[string]map[string]bool{
		"@kdex-tech/ui": {"1.4.0": true},
		"@acme/widget":  {"1.0.0": true, "2.0.0": true},
	}

	t.Run("the version no source declares any more is dropped", func(t *testing.T) {
		out, dropped, waiting := settlePackageVersions(
			[]kdexv1alpha1.PackageReference{pkgRef("@kdex-tech/ui", "1.2.18"), pkgRef("@kdex-tech/ui", "1.4.0"), pkgRef("lit", "3.0.0")}, live)
		assert.False(t, waiting)
		assert.Equal(t, []kdexv1alpha1.PackageReference{pkgRef("@kdex-tech/ui", "1.4.0"), pkgRef("lit", "3.0.0")}, out)
		assert.Equal(t, []kdexv1alpha1.PackageReference{pkgRef("@kdex-tech/ui", "1.2.18")}, dropped)
	})

	t.Run("two live versions are both kept: a real conflict", func(t *testing.T) {
		refs := []kdexv1alpha1.PackageReference{pkgRef("@acme/widget", "1.0.0"), pkgRef("@acme/widget", "2.0.0")}
		out, dropped, waiting := settlePackageVersions(refs, live)
		assert.False(t, waiting)
		assert.Equal(t, refs, out)
		assert.Empty(t, dropped)
	})

	t.Run("no live version: the change is still in flight", func(t *testing.T) {
		refs := []kdexv1alpha1.PackageReference{pkgRef("@kdex-tech/ui", "1.2.18"), pkgRef("@kdex-tech/ui", "1.3.0")}
		out, dropped, waiting := settlePackageVersions(refs, live)
		assert.True(t, waiting)
		assert.Equal(t, refs, out)
		assert.Empty(t, dropped)
	})

	t.Run("one version per package is left alone, even if no source declares it", func(t *testing.T) {
		refs := []kdexv1alpha1.PackageReference{pkgRef("@kdex-tech/ui", "1.2.18")}
		out, dropped, waiting := settlePackageVersions(refs, live)
		assert.False(t, waiting)
		assert.Equal(t, refs, out)
		assert.Empty(t, dropped)
	})
}

// libraryPage is a page bound to the conflict host whose handler, in the host
// handler's page store, was rendered with packageRefs.
func libraryPage(name, basePath string, packageRefs ...kdexv1alpha1.PackageReference) (*kdexv1alpha1.KDexPage, page.PageHandler) {
	p := &kdexv1alpha1.KDexPage{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: conflictNamespace, Generation: 1},
		Spec: kdexv1alpha1.KDexPageSpec{
			HostRef: corev1.LocalObjectReference{Name: conflictHost},
		},
	}
	p.Spec.BasePath = basePath
	p.Status.ObservedGeneration = 1
	p.Status.Conditions = []metav1.Condition{{
		Type: string(kdexv1alpha1.ConditionTypeReady), Status: metav1.ConditionTrue, Reason: "ReconcileSuccess",
	}}
	return p, page.PageHandler{Name: name, Page: &p.Spec, PackageReferences: packageRefs}
}

// declaredBy records src as the source of every package the handler holds,
// as the page reconcile does (packageSources).
func declaredBy(h page.PageHandler, src client.Object) page.PageHandler {
	h.PackageSources = map[string][]kdexv1alpha1.KDexObjectReference{}
	for _, ref := range h.PackageReferences {
		h.PackageSources[page.PackageKey(ref)] = []kdexv1alpha1.KDexObjectReference{sourceOf(src)}
	}
	return h
}

// buildingPackages is the host's KDexInternalPackageReferences while its
// packages image (re)builds, so the reconcile needs no registry.
func buildingPackages() *kdexv1alpha1.KDexInternalPackageReferences {
	ipr := &kdexv1alpha1.KDexInternalPackageReferences{
		ObjectMeta: metav1.ObjectMeta{Name: conflictHost, Namespace: conflictNamespace},
		Spec:       kdexv1alpha1.KDexInternalPackageReferencesSpec{HostRef: corev1.LocalObjectReference{Name: conflictHost}},
	}
	ipr.Status.Conditions = []metav1.Condition{{
		Type: string(kdexv1alpha1.ConditionTypeReady), Status: metav1.ConditionFalse, Reason: "Building",
	}}
	return ipr
}

func storedPackageRefs(t *testing.T, c client.Client) []kdexv1alpha1.PackageReference {
	t.Helper()
	var ipr kdexv1alpha1.KDexInternalPackageReferences
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: conflictHost, Namespace: conflictNamespace}, &ipr))
	return ipr.Spec.PackageReferences
}

// The rsi-dev transient of #327: nexus moved kdex-default-script-library
// from @kdex-tech/ui 1.2.18 to 1.4.0. Every page reaches the library through
// its archetype, and the pages re-render one by one, so for a moment the page
// store held some pages at 1.2.18 and some at 1.4.0. The host reconcile ran
// in that window (42 times in a second) and failed each time with "package
// @kdex-tech/ui is referenced at two versions". 1.2.18 is declared by no
// source any more: the host takes 1.4.0 and converges without Degraded.
func TestInternalHostPackages_LibraryVersionChangeConverges(t *testing.T) {
	library := &kdexv1alpha1.KDexClusterScriptLibrary{
		ObjectMeta: metav1.ObjectMeta{Name: "kdex-default-script-library"},
		Spec: kdexv1alpha1.KDexScriptLibrarySpec{
			PackageReference: &kdexv1alpha1.PackageReference{Name: "@kdex-tech/ui", Version: "1.4.0"},
		},
	}
	stale, staleHandler := libraryPage("page-a", "/a", pkgRef("@kdex-tech/ui", "1.2.18"))
	fresh, freshHandler := libraryPage("page-b", "/b", pkgRef("@kdex-tech/ui", "1.4.0"))

	var conflicts atomic.Int32
	r, c := conflictReconciler(t, &conflicts, library, stale, fresh, buildingPackages())
	r.HostHandler.Pages.Set(declaredBy(staleHandler, library))
	r.HostHandler.Pages.Set(declaredBy(freshHandler, library))

	_, err := reconcileConflictHost(t, r)
	require.NoError(t, err, "a library version change in flight is not an error")
	ih := storedConflictHost(t, c)
	assert.False(t, meta.IsStatusConditionTrue(ih.Status.Conditions, string(kdexv1alpha1.ConditionTypeDegraded)), "%+v", ih.Status.Conditions)
	assert.Equal(t, []kdexv1alpha1.PackageReference{pkgRef("@kdex-tech/ui", "1.4.0")}, storedPackageRefs(t, c),
		"the packages image is built with the version the library declares now")

	// page-a re-renders at 1.4.0: same outcome, nothing dropped.
	_, staleHandler = libraryPage("page-a", "/a", pkgRef("@kdex-tech/ui", "1.4.0"))
	r.HostHandler.Pages.Set(declaredBy(staleHandler, library))
	_, err = reconcileConflictHost(t, r)
	require.NoError(t, err)
	assert.Equal(t, []kdexv1alpha1.PackageReference{pkgRef("@kdex-tech/ui", "1.4.0")}, storedPackageRefs(t, c))
}

// While no live source declares any of the versions (the library moved again
// before the pages caught up), the host waits: a short requeue, no error, no
// Degraded, the status it had kept.
func TestInternalHostPackages_NoLiveVersionWaits(t *testing.T) {
	library := &kdexv1alpha1.KDexClusterScriptLibrary{
		ObjectMeta: metav1.ObjectMeta{Name: "kdex-default-script-library"},
		Spec: kdexv1alpha1.KDexScriptLibrarySpec{
			PackageReference: &kdexv1alpha1.PackageReference{Name: "@kdex-tech/ui", Version: "1.5.0"},
		},
	}
	a, aHandler := libraryPage("page-a", "/a", pkgRef("@kdex-tech/ui", "1.2.18"))
	b, bHandler := libraryPage("page-b", "/b", pkgRef("@kdex-tech/ui", "1.4.0"))

	var conflicts atomic.Int32
	r, c := conflictReconciler(t, &conflicts, library, a, b, buildingPackages())
	r.HostHandler.Pages.Set(declaredBy(aHandler, library))
	r.HostHandler.Pages.Set(declaredBy(bHandler, library))

	res, err := reconcileConflictHost(t, r)
	require.NoError(t, err)
	assert.Positive(t, res.RequeueAfter)
	assert.LessOrEqual(t, res.RequeueAfter, r.RequeueDelay)
	assertStillReady(t, c)
}

// The wait is bounded: versions that no source declares for 60 s are not
// converging (a library was deleted while pages still hold its versions, or
// a page that never re-renders). The host reports the two-versions error,
// Degraded, instead of waiting forever with its old status (#327).
func TestInternalHostPackages_NoLiveVersionWaitIsBounded(t *testing.T) {
	library := &kdexv1alpha1.KDexClusterScriptLibrary{
		ObjectMeta: metav1.ObjectMeta{Name: "kdex-default-script-library"},
		Spec: kdexv1alpha1.KDexScriptLibrarySpec{
			PackageReference: &kdexv1alpha1.PackageReference{Name: "@kdex-tech/ui", Version: "1.5.0"},
		},
	}
	a, aHandler := libraryPage("page-a", "/a", pkgRef("@kdex-tech/ui", "1.2.18"))
	b, bHandler := libraryPage("page-b", "/b", pkgRef("@kdex-tech/ui", "1.4.0"))

	var conflicts atomic.Int32
	r, c := conflictReconciler(t, &conflicts, library, a, b, buildingPackages())
	r.HostHandler.Pages.Set(declaredBy(aHandler, library))
	r.HostHandler.Pages.Set(declaredBy(bHandler, library))
	start := time.Now()
	r.now = func() time.Time { return start }

	res, err := reconcileConflictHost(t, r)
	require.NoError(t, err)
	assert.Positive(t, res.RequeueAfter)
	assertStillReady(t, c)

	soon := start.Add(30 * time.Second)
	r.now = func() time.Time { return soon }
	res, err = reconcileConflictHost(t, r)
	require.NoError(t, err, "still within the bound")
	assert.Positive(t, res.RequeueAfter)

	later := start.Add(61 * time.Second)
	r.now = func() time.Time { return later }
	_, err = reconcileConflictHost(t, r)
	require.Error(t, err, "past the bound the wait is a fault")
	assert.Contains(t, err.Error(), "package @kdex-tech/ui is referenced at two versions")
	assert.True(t, meta.IsStatusConditionTrue(storedConflictHost(t, c).Status.Conditions, string(kdexv1alpha1.ConditionTypeDegraded)))
}

// Only the sources this host reaches decide which version is live. A library
// in another namespace that no page of this host uses, still declaring the
// old version, must not keep that version alive and bring back the
// two-versions error (#327).
func TestInternalHostPackages_UnrelatedLibraryDoesNotKeepAStaleVersionLive(t *testing.T) {
	library := &kdexv1alpha1.KDexClusterScriptLibrary{
		ObjectMeta: metav1.ObjectMeta{Name: "kdex-default-script-library"},
		Spec: kdexv1alpha1.KDexScriptLibrarySpec{
			PackageReference: &kdexv1alpha1.PackageReference{Name: "@kdex-tech/ui", Version: "1.4.0"},
		},
	}
	unrelated := &kdexv1alpha1.KDexScriptLibrary{
		ObjectMeta: metav1.ObjectMeta{Name: "someone-elses-library", Namespace: "elsewhere"},
		Spec: kdexv1alpha1.KDexScriptLibrarySpec{
			PackageReference: &kdexv1alpha1.PackageReference{Name: "@kdex-tech/ui", Version: "1.2.18"},
		},
	}
	stale, staleHandler := libraryPage("page-a", "/a", pkgRef("@kdex-tech/ui", "1.2.18"))
	fresh, freshHandler := libraryPage("page-b", "/b", pkgRef("@kdex-tech/ui", "1.4.0"))

	var conflicts atomic.Int32
	r, c := conflictReconciler(t, &conflicts, library, unrelated, stale, fresh, buildingPackages())
	r.HostHandler.Pages.Set(declaredBy(staleHandler, library))
	r.HostHandler.Pages.Set(declaredBy(freshHandler, library))

	_, err := reconcileConflictHost(t, r)
	require.NoError(t, err)
	assert.False(t, meta.IsStatusConditionTrue(storedConflictHost(t, c).Status.Conditions, string(kdexv1alpha1.ConditionTypeDegraded)))
	assert.Equal(t, []kdexv1alpha1.PackageReference{pkgRef("@kdex-tech/ui", "1.4.0")}, storedPackageRefs(t, c))
}

// Two different user-authored references to two versions of one package,
// both still declared, stay a hard error: the host is Degraded naming them.
func TestInternalHostPackages_GenuineTwoVersionsStillErrors(t *testing.T) {
	appV1 := &kdexv1alpha1.KDexApp{
		ObjectMeta: metav1.ObjectMeta{Name: "widget-v1", Namespace: conflictNamespace},
		Spec:       kdexv1alpha1.KDexAppSpec{PackageReference: pkgRef("@acme/widget", "1.0.0")},
	}
	appV2 := &kdexv1alpha1.KDexApp{
		ObjectMeta: metav1.ObjectMeta{Name: "widget-v2", Namespace: conflictNamespace},
		Spec:       kdexv1alpha1.KDexAppSpec{PackageReference: pkgRef("@acme/widget", "2.0.0")},
	}
	a, aHandler := libraryPage("page-a", "/a", pkgRef("@acme/widget", "1.0.0"))
	b, bHandler := libraryPage("page-b", "/b", pkgRef("@acme/widget", "2.0.0"))

	var conflicts atomic.Int32
	r, c := conflictReconciler(t, &conflicts, appV1, appV2, a, b, buildingPackages())
	r.HostHandler.Pages.Set(declaredBy(aHandler, appV1))
	r.HostHandler.Pages.Set(declaredBy(bHandler, appV2))

	_, err := reconcileConflictHost(t, r)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "package @acme/widget is referenced at two versions, 1.0.0 and 2.0.0")
	ih := storedConflictHost(t, c)
	assert.True(t, meta.IsStatusConditionTrue(ih.Status.Conditions, string(kdexv1alpha1.ConditionTypeDegraded)), "%+v", ih.Status.Conditions)
}
