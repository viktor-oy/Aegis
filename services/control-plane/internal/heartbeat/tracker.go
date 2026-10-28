package heartbeat

import (
	"container/heap"
	"sync"
	"time"

	"github.com/aegis/aegis/services/control-plane/internal/state"
)

type WorkerState struct {
	WorkerID        string
	LastHeartbeatAt time.Time
	DeadlineAt      time.Time
	State           state.WorkerHealthState
	Generation      uint64
}

type HeartbeatDeadline struct {
	WorkerID   string
	DeadlineAt time.Time
	Generation uint64
}

type Tracker struct {
	mu      sync.Mutex
	timeout time.Duration
	workers map[string]WorkerState
	queue   deadlineHeap
	// retired holds workers that said goodbye (graceful shutdown) and when we heard it. Anything
	// received before that instant is a late delivery from the old connection and must not bring
	// the worker back; it would only expire later into a false missed_heartbeat.
	retired map[string]time.Time
}

func NewTracker(timeout time.Duration) *Tracker {
	return &Tracker{
		timeout: timeout,
		workers: map[string]WorkerState{},
		queue:   deadlineHeap{},
		retired: map[string]time.Time{},
	}
}

// Forget stops tracking a worker that shut down gracefully. Stale heap entries are skipped by
// the generation check, same as for re-observed workers.
func (t *Tracker) Forget(workerID string, at time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.workers, workerID)
	t.retired[workerID] = at
	t.gcRetiredLocked(at)
}

// Retired reports whether a sample received at receivedAt belongs to a worker that has already
// shut down. A sample received after the goodbye means the ID is back (same-ID restart).
func (t *Tracker) Retired(workerID string, receivedAt time.Time) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	at, ok := t.retired[workerID]
	return ok && !receivedAt.After(at)
}

func (t *Tracker) gcRetiredLocked(now time.Time) {
	// A late delivery older than a couple of expiry periods is not coming anymore.
	for id, at := range t.retired {
		if now.Sub(at) > 2*t.timeout {
			delete(t.retired, id)
		}
	}
}

func (t *Tracker) Observe(workerID string, monotonicNow time.Time) WorkerState {
	t.mu.Lock()
	defer t.mu.Unlock()

	if at, ok := t.retired[workerID]; ok {
		if !monotonicNow.After(at) {
			return t.workers[workerID]
		}
		delete(t.retired, workerID)
	}

	current := t.workers[workerID]
	current.WorkerID = workerID
	current.LastHeartbeatAt = monotonicNow
	current.DeadlineAt = monotonicNow.Add(t.timeout)
	current.State = state.WorkerHealthy
	current.Generation++
	t.workers[workerID] = current
	heap.Push(&t.queue, HeartbeatDeadline{
		WorkerID:   workerID,
		DeadlineAt: current.DeadlineAt,
		Generation: current.Generation,
	})
	return current
}

func (t *Tracker) NextDeadline() (HeartbeatDeadline, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for t.queue.Len() > 0 {
		item := t.queue[0]
		current, ok := t.workers[item.WorkerID]
		if !ok || current.Generation != item.Generation {
			heap.Pop(&t.queue)
			continue
		}
		return item, true
	}
	return HeartbeatDeadline{}, false
}

func (t *Tracker) Expired(monotonicNow time.Time) []WorkerState {
	t.mu.Lock()
	defer t.mu.Unlock()

	var expired []WorkerState
	for t.queue.Len() > 0 {
		item := t.queue[0]
		if monotonicNow.Before(item.DeadlineAt) {
			break
		}
		heap.Pop(&t.queue)
		current, ok := t.workers[item.WorkerID]
		if !ok || current.Generation != item.Generation {
			continue
		}
		if monotonicNow.Before(current.DeadlineAt) {
			continue
		}
		current.State = state.WorkerSuspected
		t.workers[item.WorkerID] = current
		expired = append(expired, current)
	}
	return expired
}

func (t *Tracker) Snapshot(workerID string) (WorkerState, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	current, ok := t.workers[workerID]
	return current, ok
}

type deadlineHeap []HeartbeatDeadline

func (h deadlineHeap) Len() int { return len(h) }

func (h deadlineHeap) Less(i, j int) bool {
	if h[i].DeadlineAt.Equal(h[j].DeadlineAt) {
		return h[i].WorkerID < h[j].WorkerID
	}
	return h[i].DeadlineAt.Before(h[j].DeadlineAt)
}

func (h deadlineHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *deadlineHeap) Push(x any) { *h = append(*h, x.(HeartbeatDeadline)) }

func (h *deadlineHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}
