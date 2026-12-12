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
	"time"

	"golang.org/x/time/rate"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// maxReconcileBackoff caps how long a controller a serving host waits on
// (KDexInternalHost, KDexPage, KDexInternalUtilityPage,
// KDexInternalTranslation) waits before retrying an item that keeps failing.
//
// controller-runtime's default limiter backs an item off 5 ms x 2^n, capped
// at 1000 s, and only a successful reconcile resets it. On rsi-dev a library
// version change made the KDexInternalHost reconcile fail 42 times within a
// second, which put its next error retry minutes out; a later one-off
// failure then waited that long while the host showed not-ready though it
// was serving. A minute bounds that wait and is still far above the backoff
// a real fault needs. See kdex-tech/host-manager#327.
const maxReconcileBackoff = 60 * time.Second

// maxExternalReconcileBackoff caps the backoff of the controllers whose
// reconciles reach outside the cluster or start work in it on every retry:
// KDexInternalPackageReferences pulls from the OCI registry and writes the
// packages Job, KDexFunction builds and deploys. Retried once a minute
// through a registry outage they would press its rate limits for nothing;
// nothing serving waits on their retry as closely as on the host's.
const maxExternalReconcileBackoff = 5 * time.Minute

// newReconcileRateLimiter is controller-runtime's classic controller limiter
// (per-item exponential backoff, plus an overall 10 qps / 100 burst bucket)
// with the per-item backoff capped at maxBackoff.
func newReconcileRateLimiter(maxBackoff time.Duration) workqueue.TypedRateLimiter[reconcile.Request] {
	return workqueue.NewTypedMaxOfRateLimiter(
		workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](5*time.Millisecond, maxBackoff),
		&workqueue.TypedBucketRateLimiter[reconcile.Request]{Limiter: rate.NewLimiter(rate.Limit(10), 100)},
	)
}

// hostControllerOptions are the controller options every host-manager
// controller is built with: its named logger and its own rate limiter,
// capping its backoff at maxBackoff (a limiter holds per-item state, so
// controllers never share one).
func hostControllerOptions(name string, mgr ctrl.Manager, maxBackoff time.Duration) controller.TypedOptions[reconcile.Request] {
	return controller.TypedOptions[reconcile.Request]{
		LogConstructor: LogConstructor(name, mgr),
		RateLimiter:    newReconcileRateLimiter(maxBackoff),
	}
}
