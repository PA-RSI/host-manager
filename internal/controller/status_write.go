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
	"context"
	"sync"
	"time"

	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// ownStatusWriteRecent is how long after this process's own status write to
// an object a cached read of that object is not trusted to show it. The
// informer delivers a write within ms to seconds; ten seconds is far past
// that, and still short enough that a stale read can cost at most one
// redundant write.
const ownStatusWriteRecent = 10 * time.Second

// statusConflictRequeueDelay is how soon a reconcile whose status write lost
// an optimistic-lock race (usually: its read was older than the object)
// tries again, by then against a cache that has caught up.
const statusConflictRequeueDelay = 50 * time.Millisecond

// statusPtr is a pointer to a status type that can deep-copy itself.
type statusPtr[S any] interface {
	*S
	DeepCopy() *S
}

// lastStatusWrite is the last status one controller of this process wrote to
// one object, with the resourceVersion the write returned and when it was
// made.
type lastStatusWrite[S any] struct {
	status *S
	rv     string
	at     time.Time
}

// lastStatusWrites remembers, per object, the last status a controller of
// this process wrote. Each controller keeps its own; entries older than
// ownStatusWriteRecent are pruned as new ones are made, so it holds only the
// objects written in the last few seconds.
type lastStatusWrites[S any] struct {
	mu   sync.Mutex
	last map[types.NamespacedName]lastStatusWrite[S]
}

// remember records status as the last one written to key.
func (w *lastStatusWrites[S]) remember(key types.NamespacedName, status *S, rv string, at time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.last == nil {
		w.last = make(map[types.NamespacedName]lastStatusWrite[S])
	}
	for k, l := range w.last {
		if at.Sub(l.at) >= ownStatusWriteRecent {
			delete(w.last, k)
		}
	}
	w.last[key] = lastStatusWrite[S]{status: status, rv: rv, at: at}
}

// unchanged reports whether a computed status need not be written: it equals
// the observed one, and that observation can be trusted. It cannot when this
// process wrote a different status within ownStatusWriteRecent: the read may
// predate that write. On rsi-dev a reconcile failed and wrote Degraded; its
// error retry ran 5 ms later, read the host from a cache that still held
// Ready, computed Ready and skipped the write as unchanged. The event for the
// Degraded write was this process's own, so nothing woke the host again and
// it showed Degraded, while serving, until the resync minutes later. See
// kdex-tech/host-manager#327.
//
// Writing in that case is safe either way. If the cache is behind, the write
// carries the stale resourceVersion and is refused with a 409, and the
// reconcile requeues to read again; if it is not, the status lands. When the
// computed status is the one last written, the observation agrees with it
// and the skip stands, so a steady state still writes nothing (#102).
func (w *lastStatusWrites[S]) unchanged(key types.NamespacedName, observed, computed *S, equal func(a, b *S) bool, now time.Time) (bool, *lastStatusWrite[S]) {
	if !equal(observed, computed) {
		return false, nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	last, ok := w.last[key]
	if !ok || now.Sub(last.at) >= ownStatusWriteRecent || equal(last.status, computed) {
		return true, nil
	}
	return false, &last
}

// plainStatusUpdate is the update for writeStatusIfChanged that writes obj's
// status subresource as is, with no damping.
func plainStatusUpdate(ctx context.Context, c client.StatusClient, obj client.Object) func() (time.Duration, error) {
	return func() (time.Duration, error) {
		return 0, c.Status().Update(ctx, obj)
	}
}

// writeStatusIfChanged is the deferred status write every host-manager
// controller ends its reconcile with. It writes obj's computed status unless
// it is unchanged (see lastStatusWrites.unchanged): an unconditional
// Status().Update() bumps resourceVersion on every reconcile and re-fires
// every watch on the object, and a reconciler that pulses a transient
// "Reconciling" condition loops on its own writes (#102, #126, #131).
//
// update makes the write. It may decline to write yet and return how long to
// wait (the KDexInternalHost damps its writes, see updateStatus); the
// reconcile then requeues after that, unless it is already returning an
// error. A conflict is not returned as an error: the read was older than the
// object, and a requeue reads it again. Any other failure is returned in
// place of the reconcile's result.
func writeStatusIfChanged[S any, P statusPtr[S]](
	ctx context.Context,
	w *lastStatusWrites[S],
	obj client.Object,
	observed, computed *S,
	equal func(a, b *S) bool,
	now time.Time,
	update func() (time.Duration, error),
	res *ctrl.Result,
	err *error,
) {
	log := logf.FromContext(ctx)
	key := client.ObjectKeyFromObject(obj)

	unchanged, last := w.unchanged(key, observed, computed, equal, now)
	if unchanged {
		log.V(3).Info("status unchanged, skipping update", "res", *res)
		return
	}
	if last != nil {
		log.V(1).Info("status looks unchanged, but this process wrote a different one since that read; writing it",
			"lastWrittenResourceVersion", last.rv, "readResourceVersion", obj.GetResourceVersion(), "writtenAgo", now.Sub(last.at))
	}

	wait, updateErr := update()
	if wait > 0 {
		log.V(2).Info("status changed again within a second of this process's last write; deferring it", "after", wait)
		if *err == nil && (res.RequeueAfter == 0 || res.RequeueAfter > wait) {
			res.RequeueAfter = wait
		}
		return
	}
	if updateErr != nil {
		if kerrors.IsConflict(updateErr) {
			*err = nil
			*res = ctrl.Result{RequeueAfter: statusConflictRequeueDelay}
		} else {
			*err = updateErr
			*res = ctrl.Result{}
		}
		return
	}
	w.remember(key, P(computed).DeepCopy(), obj.GetResourceVersion(), now)
}
