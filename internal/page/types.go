package page

import (
	entitlements "github.com/kdex-tech/entitlements/go"
	kdexv1alpha1 "kdex.dev/crds/api/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type PageHandler struct {
	Content            map[string]PackedContent
	Footer             string
	Header             string
	MainTemplate       string
	Name               string
	Navigations        map[string]string
	PackageReferences  []kdexv1alpha1.PackageReference
	Page               *kdexv1alpha1.KDexPageSpec
	ParsedRequirements *entitlements.ParsedRequirements
	RequiredBackends   []kdexv1alpha1.KDexObjectReference
	Scripts            []kdexv1alpha1.ScriptDef
	Status             *kdexv1alpha1.KDexObjectStatus
	UtilityPage        *kdexv1alpha1.KDexUtilityPageSpec

	// PackageSources are, by PackageKey, the objects (script libraries and
	// apps) that declared each of PackageReferences when the page was
	// rendered. The host reads them now to tell a version a page still holds
	// from one a source it reaches declares. See kdex-tech/host-manager#327.
	PackageSources map[string][]kdexv1alpha1.KDexObjectReference
	// ScriptLibraries are the script libraries the page reached when it was
	// rendered: its own, and its archetype's, header's, footer's and
	// navigations'. A change to any of them re-renders the page (#327).
	ScriptLibraries []kdexv1alpha1.KDexObjectReference

	checksum string
}

// PackageKey is how PageHandler.PackageSources keys a package reference:
// name@version.
func PackageKey(ref kdexv1alpha1.PackageReference) string {
	return ref.Name + "@" + ref.Version
}

type PackedContent struct {
	AppName           string
	AppGeneration     string
	Attributes        map[string]string
	Content           string
	CustomElementName string
	Slot              string
}

type ResolvedContentEntry struct {
	App     *kdexv1alpha1.KDexAppSpec
	AppObj  client.Object
	Content PackedContent
}

type ResolvedNavigation struct {
	Generation int64
	Name       string
	Spec       *kdexv1alpha1.KDexPageNavigationSpec
}
