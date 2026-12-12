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

	kerrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
)

// conflictRequeueDelay is how soon a reconcile that lost an optimistic-lock
// race writing an owned object tries again.
const conflictRequeueDelay = time.Second

// transientRequeue lets a reconcile end on a transient state without
// reporting it as a fault. One is made per reconcile; when keepStatus is set
// the reconcile's deferred status write writes nothing, so the object keeps
// the status it had (Ready stays Ready) and the reconcile requeues soon.
//
// The transient states are an optimistic-lock conflict (onConflict) and a
// convergence still in flight (wait).
//
// A 409 Conflict from creating, updating or patching an owned object is
// ordinary concurrency (the informer cache had not yet seen the latest
// resourceVersion) and a re-read fixes it. Reporting it as Degraded /
// Ready=False, and returning it as an error, made the host show not-ready
// until the next retry, and an error retry is subject to controller-runtime's
// per-item exponential backoff: on rsi-dev a conflict on the packages
// Deployment kept a serving host Degraded for ten minutes. See
// kdex-tech/host-manager#327.
type transientRequeue struct {
	keepStatus bool
}

// onConflict reports whether err is an optimistic-lock conflict and, if so,
// marks the status kept and returns the fast requeue to return in place of
// the error.
func (t *transientRequeue) onConflict(err error) (ctrl.Result, bool) {
	if !kerrors.IsConflict(err) {
		return ctrl.Result{}, false
	}
	t.keepStatus = true
	return ctrl.Result{RequeueAfter: conflictRequeueDelay}, true
}

// wait marks the status kept and returns a requeue after d, for a reconcile
// that found a state still converging rather than a fault.
func (t *transientRequeue) wait(d time.Duration) ctrl.Result {
	t.keepStatus = true
	return ctrl.Result{RequeueAfter: d}
}
