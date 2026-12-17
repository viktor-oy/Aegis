package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/aegis/aegis/services/control-plane/internal/detection"
	"github.com/aegis/aegis/services/control-plane/internal/hashring"
	"github.com/aegis/aegis/services/control-plane/internal/heartbeat"
	"github.com/aegis/aegis/services/control-plane/internal/incident"
	"github.com/aegis/aegis/services/control-plane/internal/state"
)

var ErrResourceExhausted = errors.New("control-plane ingest queue exhausted")

type RingProvider interface {
	Owner(workerID string) (hashring.Member, bool)
}

type Directive struct {
	Type          string
	OwnerHint     string
	Message       string
	CorrelationID string
}

type ControlPlane struct {
	id      string
	address string
	ring    RingProvider
	manager *incident.Manager
	tracker *heartbeat.Tracker
	timeout time.Duration
	queue   chan state.TelemetrySample
	windows map[string]*detection.Window
	rules   detection.Rules
	mu      sync.Mutex
}

func New(id string, address string, ring RingProvider, manager *incident.Manager, queueSize int, heartbeatTimeout time.Duration) *ControlPlane {
	if queueSize <= 0 {
		queueSize = 64
	}
	rules := detection.DefaultRules()
	return &ControlPlane{
		id:      id,
		address: address,
		ring:    ring,
		manager: manager,
		tracker: heartbeat.NewTracker(heartbeatTimeout),
		timeout: 25 * time.Millisecond,
		queue:   make(chan state.TelemetrySample, queueSize),
		windows: map[string]*detection.Window{},
		rules:   rules,
	}
}

func (cp *ControlPlane) UpdateRing(ring RingProvider) {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	cp.ring = ring
}

func (cp *ControlPlane) currentRing() RingProvider {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	return cp.ring
}

func (cp *ControlPlane) Ingest(ctx context.Context, sample state.TelemetrySample) (Directive, error) {
	if err := ctx.Err(); err != nil {
		slog.Warn("ingest context canceled", "component", "GRPC_SERVER", "event", "INGEST_CANCEL", "worker_id", sample.WorkerID, "error", err)
		return Directive{}, err
	}

	ring := cp.currentRing()
	owner, ok := ring.Owner(sample.WorkerID)
	if ok && owner.ID != cp.id {
		slog.Info("redirecting worker", "component", "GRPC_SERVER", "event", "WORKER_REDIRECT", "worker_id", sample.WorkerID, "from", cp.id, "to", owner.ID, "hint", owner.Address)
		return Directive{
			Type:          "redirect",
			OwnerHint:     owner.Address,
			Message:       "worker is owned by another control-plane replica",
			CorrelationID: sample.CorrelationID,
		}, nil
	}

	select {
	case cp.queue <- sample:
		slog.Debug("telemetry accepted and queued", "component", "GRPC_SERVER", "event", "TELEMETRY_QUEUED", "worker_id", sample.WorkerID, "corr_id", sample.CorrelationID, "error_type", sample.SyntheticFailureFlag)
		return Directive{Type: "accepted", CorrelationID: sample.CorrelationID}, nil
	default:
		slog.Warn("ingest queue exhausted", "component", "GRPC_SERVER", "event", "QUEUE_EXHAUSTED", "worker_id", sample.WorkerID)
		return Directive{}, ErrResourceExhausted
	}
}

func (cp *ControlPlane) addAndEvaluate(sample state.TelemetrySample) (state.DetectionResult, bool, bool) {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	window := cp.windows[sample.WorkerID]
	if window == nil {
		window = detection.NewWindow(cp.rules)
		cp.windows[sample.WorkerID] = window
	}

	if !window.IsFresh(sample) {
		return state.DetectionResult{}, false, false
	}

	window.MergeArtifacts(sample.Artifacts)
	result, detected := window.Add(sample)
	if detected {
		window.Clear()
	}
	return result, detected, true
}

// forgetWorker is the graceful-shutdown path: the agent told us it is going away (pod deleted,
// DaemonSet rollout). With pod-instance worker IDs every rollout retires IDs for good, and
// without this each of them would expire into a missed_heartbeat incident.
func (cp *ControlPlane) forgetWorker(sample state.TelemetrySample) {
	cp.tracker.Forget(sample.WorkerID, sample.ReceivedAt)
	cp.mu.Lock()
	delete(cp.windows, sample.WorkerID)
	cp.mu.Unlock()
	slog.Info("agent shut down gracefully, no longer tracking it", "component", "GRPC_SERVER", "event", "WORKER_RETIRED", "worker_id", sample.WorkerID, "node_id", sample.NodeID)
}

func (cp *ControlPlane) ProcessOne(ctx context.Context) (bool, error) {
	select {
	case sample := <-cp.queue:
		if cp.tracker.Retired(sample.WorkerID, sample.ReceivedAt) {
			// Late delivery from an agent that already said goodbye.
			return true, nil
		}
		result, detected, isFresh := cp.addAndEvaluate(sample)
		if !isFresh {
			// Drop stale or out-of-order telemetry silently
			return true, nil
		}

		cp.tracker.Observe(sample.WorkerID, sample.ReceivedAt)
		if sample.ShuttingDown {
			defer cp.forgetWorker(sample)
		}

		if detected {
			slog.Warn("failure detected for worker", "component", "GRPC_SERVER", "event", "AGENT_FAILURE_DETECTED", "worker_id", sample.WorkerID, "reason", result.Reason)
			_, _, err := cp.manager.HandleDetection(ctx, result)
			if err != nil {
				return true, fmt.Errorf("failed to handle detection for worker %s: %w", sample.WorkerID, err)
			}
			return true, nil
		}
		return true, nil
	case <-ctx.Done():
		slog.Debug("processing loop context canceled", "component", "GRPC_SERVER", "event", "PROCESS_CANCEL")
		return false, ctx.Err()
	default:
		return false, nil
	}
}

func (cp *ControlPlane) ExpireHeartbeats(ctx context.Context, monotonicNow time.Time) error {
	ring := cp.currentRing()
	// Expired() already popped the whole batch, so one failed worker can't stop the rest.
	var errs []error
	for _, expired := range cp.tracker.Expired(monotonicNow) {
		owner, ok := ring.Owner(expired.WorkerID)
		if ok && owner.ID != cp.id {
			continue
		}
		result := detection.MissedHeartbeat(expired.WorkerID, expired.DeadlineAt, "", cp.rules)
		// The agent is gone, so its last window is all the GPU context the incident report will get.
		cp.mu.Lock()
		if w := cp.windows[expired.WorkerID]; w != nil {
			if last, ok := w.Latest(); ok {
				result.NodeID, result.GPUs, result.SDCResults = last.NodeID, last.GPUs, last.SDCResults
			}
			result.Artifacts = w.Artifacts()
		}
		cp.mu.Unlock()
		if _, _, err := cp.manager.HandleDetection(ctx, result); err != nil {
			errs = append(errs, fmt.Errorf("worker %s: %w", expired.WorkerID, err))
			continue
		}
		cp.mu.Lock()
		delete(cp.windows, expired.WorkerID)
		cp.mu.Unlock()
	}
	return errors.Join(errs...)
}

func (cp *ControlPlane) QueueDepth() int {
	return len(cp.queue)
}

// NextHeartbeatDeadline returns the earliest pending heartbeat deadline from
// the min-heap. The caller uses this to set a precise timer instead of polling
// on a fixed interval.
func (cp *ControlPlane) NextHeartbeatDeadline() (heartbeat.HeartbeatDeadline, bool) {
	return cp.tracker.NextDeadline()
}
