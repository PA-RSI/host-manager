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
	kdexv1alpha1 "kdex.dev/crds/api/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/kdex-tech/host-manager/internal/page"
)

// livePackageVersions reads only the sources the host's refs record, as they
// stand now (#327).
func TestLivePackageVersions(t *testing.T) {
	library := readyClusterLibrary("lib", "1.4.0")
	gone := readyClusterLibrary("gone", "1.0.0") // never stored: deleted
	c := fake.NewClientBuilder().WithScheme(harvestScheme(t)).WithObjects(library).Build()
	ctx := context.Background()

	handler := func(name string, src *kdexv1alpha1.KDexClusterScriptLibrary, refs ...kdexv1alpha1.PackageReference) page.PageHandler {
		h := page.PageHandler{Name: name, PackageReferences: refs}
		if src != nil {
			h = declaredBy(h, src)
		}
		return h
	}

	t.Run("a source's current version is live, the one it moved off is not", func(t *testing.T) {
		h := newHostPackageSources()
		h.addPage(handler("a", library, pkgRef("@kdex-tech/ui", "1.2.18")))
		h.addPage(handler("b", library, pkgRef("@kdex-tech/ui", "1.4.0")))
		live, err := livePackageVersions(ctx, c, []kdexv1alpha1.PackageReference{pkgRef("@kdex-tech/ui", "1.2.18"), pkgRef("@kdex-tech/ui", "1.4.0")}, h)
		require.NoError(t, err)
		assert.Equal(t, map[string]map[string]bool{"@kdex-tech/ui": {"1.4.0": true}}, live)
		assert.Equal(t, map[string][]string{"@kdex-tech/ui@1.2.18": {"a"}}, h.holdersOf([]kdexv1alpha1.PackageReference{pkgRef("@kdex-tech/ui", "1.2.18")}))
	})
	t.Run("a deleted source declares nothing", func(t *testing.T) {
		h := newHostPackageSources()
		h.addPage(handler("a", gone, pkgRef("@kdex-tech/ui", "1.0.0")))
		h.addPage(handler("b", library, pkgRef("@kdex-tech/ui", "1.4.0")))
		live, err := livePackageVersions(ctx, c, []kdexv1alpha1.PackageReference{pkgRef("@kdex-tech/ui", "1.0.0"), pkgRef("@kdex-tech/ui", "1.4.0")}, h)
		require.NoError(t, err)
		assert.Equal(t, map[string]map[string]bool{"@kdex-tech/ui": {"1.4.0": true}}, live)
	})
	t.Run("a ref with no recorded source, or the host's own, is taken as live", func(t *testing.T) {
		h := newHostPackageSources()
		h.addPage(handler("a", nil, pkgRef("@kdex-tech/ui", "1.2.18")))
		h.hostScope([]kdexv1alpha1.PackageReference{pkgRef("@kdex-tech/ui", "1.3.0")})
		h.addPage(handler("b", library, pkgRef("@kdex-tech/ui", "1.4.0")))
		live, err := livePackageVersions(ctx, c, []kdexv1alpha1.PackageReference{
			pkgRef("@kdex-tech/ui", "1.2.18"), pkgRef("@kdex-tech/ui", "1.3.0"), pkgRef("@kdex-tech/ui", "1.4.0"),
		}, h)
		require.NoError(t, err)
		assert.Equal(t, map[string]map[string]bool{"@kdex-tech/ui": {"1.2.18": true, "1.3.0": true, "1.4.0": true}}, live)
	})
	t.Run("a package at one version reads nothing", func(t *testing.T) {
		h := newHostPackageSources()
		h.addPage(handler("a", gone, pkgRef("lit", "3.0.0")))
		live, err := livePackageVersions(ctx, c, []kdexv1alpha1.PackageReference{pkgRef("lit", "3.0.0")}, h)
		require.NoError(t, err)
		assert.Empty(t, live)
	})
}
