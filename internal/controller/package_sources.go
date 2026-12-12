/*
Copyright 2025.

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

import (
	"cmp"
	"context"
	"fmt"
	"reflect"
	"slices"

	kerrors "k8s.io/apimachinery/pkg/api/errors"
	kdexv1alpha1 "kdex.dev/crds/api/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kdex-tech/host-manager/internal/page"
)

// packageSources collects, as a page reconcile resolves its references, the
// package references it reaches together with the objects that declare
// them, and the script libraries it reaches. The page handler carries both
// (PageHandler.PackageSources, PageHandler.ScriptLibraries): the host decides
// a package's live versions from the sources its pages actually reach, and a
// change to a library re-renders the pages that reach it. See
// kdex-tech/host-manager#327.
type packageSources struct {
	refs      []kdexv1alpha1.PackageReference
	sources   map[string][]kdexv1alpha1.KDexObjectReference
	libraries []kdexv1alpha1.KDexObjectReference
}

// library records a script library the page reaches, and the package it
// declares, if any.
func (p *packageSources) library(obj client.Object, ref *kdexv1alpha1.PackageReference) {
	src := sourceOf(obj)
	if !slices.Contains(p.libraries, src) {
		p.libraries = append(p.libraries, src)
	}
	if ref != nil {
		p.add(src, *ref)
	}
}

// app records the package an app the page reaches declares.
func (p *packageSources) app(obj client.Object, ref kdexv1alpha1.PackageReference) {
	p.add(sourceOf(obj), ref)
}

func (p *packageSources) add(src kdexv1alpha1.KDexObjectReference, ref kdexv1alpha1.PackageReference) {
	p.refs = append(p.refs, ref)
	if p.sources == nil {
		p.sources = map[string][]kdexv1alpha1.KDexObjectReference{}
	}
	key := page.PackageKey(ref)
	if !slices.Contains(p.sources[key], src) {
		p.sources[key] = append(p.sources[key], src)
	}
}

// into sets the handler's PackageSources and ScriptLibraries, sorted, so an
// unchanged page compares equal (PageHandler.SameInput).
func (p *packageSources) into(h *page.PageHandler) {
	for _, srcs := range p.sources {
		slices.SortFunc(srcs, compareObjectReferences)
	}
	slices.SortFunc(p.libraries, compareObjectReferences)
	h.PackageSources = p.sources
	h.ScriptLibraries = p.libraries
}

func compareObjectReferences(a, b kdexv1alpha1.KDexObjectReference) int {
	return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
}

// sourceOf names obj as a reference: its kind (the Go type name, as
// ResolveKDexObjectReference resolves it; a typed object read through the
// client carries no TypeMeta), namespace and name.
func sourceOf(obj client.Object) kdexv1alpha1.KDexObjectReference {
	t := reflect.TypeOf(obj)
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return kdexv1alpha1.KDexObjectReference{Kind: t.Name(), Namespace: obj.GetNamespace(), Name: obj.GetName()}
}

// hostPackageSources is where a host reconcile's package refs came from:
// for each, by page.PackageKey, the sources that declared it when the page
// holding it rendered, and the pages holding it. See livePackageVersions
// (#327).
type hostPackageSources struct {
	// sources are the objects that declared each ref.
	sources map[string][]kdexv1alpha1.KDexObjectReference
	// holders are the pages (and utility pages) holding each ref.
	holders map[string][]string
	// current are refs known to be declared now: the host's and its
	// theme's script library, read this reconcile, and any ref a page
	// handler holds without a recorded source (taken as live, so it can
	// only keep a version, never drop one).
	current map[string]bool
}

func newHostPackageSources() *hostPackageSources {
	return &hostPackageSources{
		sources: map[string][]kdexv1alpha1.KDexObjectReference{},
		holders: map[string][]string{},
		current: map[string]bool{},
	}
}

// hostScope records refs read from their sources this reconcile.
func (h *hostPackageSources) hostScope(refs []kdexv1alpha1.PackageReference) {
	for _, ref := range refs {
		h.current[page.PackageKey(ref)] = true
	}
}

// addPage records the refs a page handler holds, with their sources.
func (h *hostPackageSources) addPage(handler page.PageHandler) {
	for _, ref := range handler.PackageReferences {
		key := page.PackageKey(ref)
		h.holders[key] = append(h.holders[key], handler.Name)
		srcs := handler.PackageSources[key]
		if len(srcs) == 0 {
			h.current[key] = true
			continue
		}
		for _, src := range srcs {
			if !slices.Contains(h.sources[key], src) {
				h.sources[key] = append(h.sources[key], src)
			}
		}
	}
}

// holdersOf maps each of refs to the pages holding it, for a log line.
func (h *hostPackageSources) holdersOf(refs []kdexv1alpha1.PackageReference) map[string][]string {
	out := make(map[string][]string, len(refs))
	for _, ref := range refs {
		key := page.PackageKey(ref)
		out[key] = h.holders[key]
	}
	return out
}

// livePackageVersions returns, by package name, the versions of the packages
// refs name at more than one version that a source this host reaches
// declares now. Those sources are the ones recorded for the refs (the
// script libraries and apps the host's pages reached when they rendered);
// each is read now, from the cache, and the version it declares now is
// live. The host's own and its theme's script library are read this
// reconcile, so their versions are live as they stand.
//
// Only the sources this host reaches count. A library in another namespace,
// or one no page uses, still declaring an old version must not keep that
// version alive (bringing the two-versions error back), nor make a version
// look stale by declaring a newer one. See settlePackageVersions (#327).
func livePackageVersions(ctx context.Context, c client.Client, refs []kdexv1alpha1.PackageReference, h *hostPackageSources) (map[string]map[string]bool, error) {
	versions := map[string]map[string]bool{}
	for _, ref := range refs {
		if versions[ref.Name] == nil {
			versions[ref.Name] = map[string]bool{}
		}
		versions[ref.Name][ref.Version] = true
	}

	live := map[string]map[string]bool{}
	mark := func(name, version string) {
		if live[name] == nil {
			live[name] = map[string]bool{}
		}
		live[name][version] = true
	}
	read := map[kdexv1alpha1.KDexObjectReference]*kdexv1alpha1.PackageReference{}
	for _, ref := range refs {
		if len(versions[ref.Name]) < 2 {
			continue
		}
		key := page.PackageKey(ref)
		if h.current[key] {
			mark(ref.Name, ref.Version)
		}
		for _, src := range h.sources[key] {
			declared, seen := read[src]
			if !seen {
				var err error
				if declared, err = declaredPackage(ctx, c, src); err != nil {
					return nil, err
				}
				read[src] = declared
			}
			if declared != nil && declared.Name == ref.Name {
				mark(declared.Name, declared.Version)
			}
		}
	}
	return live, nil
}

// declaredPackage reads src, a script library or app, and returns the
// package it declares now: nil when it declares none, or is gone.
func declaredPackage(ctx context.Context, c client.Client, src kdexv1alpha1.KDexObjectReference) (*kdexv1alpha1.PackageReference, error) {
	key := client.ObjectKey{Namespace: src.Namespace, Name: src.Name}
	var obj client.Object
	switch src.Kind {
	case "KDexScriptLibrary":
		obj = &kdexv1alpha1.KDexScriptLibrary{}
	case "KDexClusterScriptLibrary":
		obj = &kdexv1alpha1.KDexClusterScriptLibrary{}
	case "KDexApp":
		obj = &kdexv1alpha1.KDexApp{}
	case "KDexClusterApp":
		obj = &kdexv1alpha1.KDexClusterApp{}
	default:
		return nil, nil
	}
	if err := c.Get(ctx, key, obj); err != nil {
		if kerrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to read %s %s: %w", src.Kind, key, err)
	}
	switch o := obj.(type) {
	case *kdexv1alpha1.KDexScriptLibrary:
		return o.Spec.PackageReference, nil
	case *kdexv1alpha1.KDexClusterScriptLibrary:
		return o.Spec.PackageReference, nil
	case *kdexv1alpha1.KDexApp:
		return &o.Spec.PackageReference, nil
	case *kdexv1alpha1.KDexClusterApp:
		return &o.Spec.PackageReference, nil
	}
	return nil, nil
}
