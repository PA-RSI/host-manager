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
	"fmt"
	"sync"
	"time"

	"github.com/go-logr/logr"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
)

// conflictRequeueDelay is how soon a reconcile that lost an optimistic-lock
// race writing an owned object tries again.
const conflictRequeueDelay = time.Second

// A conflict streak escalates to Degraded at conflictEscalateCount
// consecutive conflicts, or once it has lasted conflictEscalateAfter. See
// transientRequeue.onConflict.
const (
	conflictEscalateCount = 10
	conflictEscalateAfter = 30 * time.Second
)

// conflictStreak is a run of consecutive reconciles of one object that each
// ended on a conflict: how many, and when the first one was.
type conflictStreak struct {
	n     int
	since time.Time
}

// conflictStreaks is a reconciler's conflict streaks, by object. It lives as
// long as the reconciler; a successful reconcile of an object ends its
// streak, so it holds only the objects conflicting now.
type conflictStreaks struct {
	mu      sync.Mutex
	streaks map[types.NamespacedName]conflictStreak
}

// add counts one more conflict for key at now and returns the streak.
func (s *conflictStreaks) add(key types.NamespacedName, now time.Time) conflictStreak {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.streaks == nil {
		s.streaks = make(map[types.NamespacedName]conflictStreak)
	}
	st, ok := s.streaks[key]
	if !ok {
		st.since = now
	}
	st.n++
	s.streaks[key] = st
	return st
}

// reset ends key's streak.
func (s *conflictStreaks) reset(key types.NamespacedName) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.streaks, key)
}

// transient returns the transientRequeue for one reconcile of the object of
// kind at key, starting at now, counting its conflicts in s.
func (s *conflictStreaks) transient(log logr.Logger, kind string, key types.NamespacedName, now time.Time) *transientRequeue {
	return &transientRequeue{streaks: s, log: log, kind: kind, key: key, now: now}
}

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
//
// A conflict that does not clear is a fault, though: another writer fighting
// over the object, or an informer that stopped catching up. Kept quiet it
// would be a 1 s update loop, forever, behind a Ready status, with nothing
// at the default log level. So the reconciler counts consecutive conflicts
// per object (conflictStreaks) and onConflict escalates a long streak.
type transientRequeue struct {
	keepStatus bool

	// conflicted: this reconcile ended on a conflict.
	conflicted bool

	// streaks counts consecutive conflicts across reconciles; nil counts
	// nothing, and never escalates.
	streaks *conflictStreaks
	log     logr.Logger
	kind    string
	key     types.NamespacedName
	now     time.Time
}

// onConflict decides how a reconcile ends on err.
//
// When err is not an optimistic-lock conflict it returns (_, false, err):
// a fault, for the caller to report. When it is one, it marks the status
// kept and returns (the fast requeue, true, nil), to return in place of the
// error; unless the object has now conflicted conflictEscalateCount times in
// a row, or for conflictEscalateAfter, when it returns (_, false, an error
// naming the object and the count): the caller marks the object Degraded
// and returns it, so controller-runtime's backoff and the error metric
// engage. Later conflicts in the streak escalate at once.
func (t *transientRequeue) onConflict(err error) (ctrl.Result, bool, error) {
	if !kerrors.IsConflict(err) {
		return ctrl.Result{}, false, err
	}
	t.conflicted = true
	if t.streaks != nil {
		st := t.streaks.add(t.key, t.now)
		if lasted := t.now.Sub(st.since); st.n >= conflictEscalateCount || lasted >= conflictEscalateAfter {
			t.log.Info("optimistic-lock conflicts persist; marking Degraded",
				"kind", t.kind, "object", t.key.String(), "conflicts", st.n, "since", st.since, "err", err.Error())
			return ctrl.Result{}, false, fmt.Errorf("%s %s: %d consecutive conflicts writing owned objects in %s: %w",
				t.kind, t.key, st.n, lasted.Round(time.Second), err)
		}
	}
	t.keepStatus = true
	return ctrl.Result{RequeueAfter: conflictRequeueDelay}, true, nil
}

// settle ends the object's conflict streak when its reconcile succeeded: it
// returned no error and did not end on a conflict. Call it with the
// reconcile's error from its deferred status write.
func (t *transientRequeue) settle(err error) {
	if t.streaks == nil || t.conflicted || err != nil {
		return
	}
	t.streaks.reset(t.key)
}

// wait marks the status kept and returns a requeue after d, for a reconcile
// that found a state still converging rather than a fault.
func (t *transientRequeue) wait(d time.Duration) ctrl.Result {
	t.keepStatus = true
	return ctrl.Result{RequeueAfter: d}
}
