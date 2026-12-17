package incident

import (
	"context"
	"errors"
	"github.com/aegis/aegis/services/control-plane/internal/testutil"
	"testing"
	"time"

	"github.com/aegis/aegis/services/control-plane/internal/membership"
	"github.com/aegis/aegis/services/control-plane/internal/state"
)

type failingDiagnostics struct{}

func (failingDiagnostics) TriggerDiagnostics(context.Context, state.DiagnosticRequest) (state.DiagnosticBundle, error) {
	return state.DiagnosticBundle{}, errors.New("agent not reachable")
}

type okDiagnostics struct{}

func (okDiagnostics) TriggerDiagnostics(_ context.Context, req state.DiagnosticRequest) (state.DiagnosticBundle, error) {
	return state.DiagnosticBundle{
		WorkerID:         req.WorkerID,
		IncidentID:       req.IncidentID,
		CollectedAt:      req.RequestedAt,
		DiagnosticStatus: "complete",
		Payload:          map[string]any{"ok": true},
		CorrelationID:    req.CorrelationID,
	}, nil
}

func TestDeterministicIDStableInBucket(t *testing.T) {
	ts := time.Date(2026, 3, 4, 9, 12, 33, 0, time.UTC)
	left := DeterministicID("worker-a", state.FailureECCBurst, ts, time.Minute)
	right := DeterministicID("worker-a", state.FailureECCBurst, ts.Add(20*time.Second), time.Minute)
	if left != right {
		t.Fatalf("incident ID should be stable within bucket: %s != %s", left, right)
	}
}

func TestDeterministicIDDiffersAcrossBuckets(t *testing.T) {
	ts1 := time.Date(2026, 3, 4, 9, 12, 0, 0, time.UTC)
	ts2 := time.Date(2026, 3, 4, 9, 13, 0, 0, time.UTC) // next minute
	left := DeterministicID("worker-a", state.FailureECCBurst, ts1, time.Minute)
	right := DeterministicID("worker-a", state.FailureECCBurst, ts2, time.Minute)
	if left == right {
		t.Fatalf("incident ID should differ across buckets: %s == %s", left, right)
	}
}

func TestDeterministicIDDiffersForDifferentWorkers(t *testing.T) {
	ts := time.Date(2026, 3, 4, 9, 12, 0, 0, time.UTC)
	left := DeterministicID("worker-a", state.FailureECCBurst, ts, time.Minute)
	right := DeterministicID("worker-b", state.FailureECCBurst, ts, time.Minute)
	if left == right {
		t.Fatal("incident ID should differ for different workers")
	}
}

func TestDeterministicIDDiffersForDifferentFailureTypes(t *testing.T) {
	ts := time.Date(2026, 3, 4, 9, 12, 0, 0, time.UTC)
	left := DeterministicID("worker-a", state.FailureECCBurst, ts, time.Minute)
	right := DeterministicID("worker-a", state.FailureGPUOverheat, ts, time.Minute)
	if left == right {
		t.Fatal("incident ID should differ for different failure types")
	}
}

func TestDeterministicIDHasIncPrefix(t *testing.T) {
	ts := time.Date(2026, 3, 4, 9, 12, 0, 0, time.UTC)
	id := DeterministicID("worker-a", state.FailureECCBurst, ts, time.Minute)
	if len(id) < 4 || id[:4] != "inc_" {
		t.Fatalf("incident ID should start with 'inc_', got %s", id)
	}
}

func TestHandleDetectionPublishesDegradedDiagnostics(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	manager := NewManager(store, pub, failingDiagnostics{}, "cp-test", time.Minute)
	ts := time.Date(2026, 3, 10, 14, 1, 0, 0, time.UTC)
	inc, opened, err := manager.HandleDetection(context.Background(), state.DetectionResult{
		WorkerID:      "worker-a",
		FailureType:   state.FailureMissedHeartbeat,
		Severity:      state.SeverityCritical,
		Reason:        "deadline expired",
		ObservedAt:    ts,
		CorrelationID: "corr-1",
	})
	if err != nil || !opened {
		t.Fatalf("expected opened incident, opened=%v err=%v", opened, err)
	}
	if inc.State != state.WorkerReportRequested {
		t.Fatalf("unexpected final state %s", inc.State)
	}
	if got := len(pub.Events()); got != 4 {
		t.Fatalf("expected 4 events, got %d", got)
	}
	if store.AcquireLockCalls() == 0 {
		t.Fatalf("expected AcquireFSMLock to be called")
	}
}

func TestHandleDetectionWithSuccessfulDiagnostics(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	manager := NewManager(store, pub, okDiagnostics{}, "cp-test", time.Minute)
	ts := time.Date(2026, 3, 10, 14, 1, 0, 0, time.UTC)
	inc, opened, err := manager.HandleDetection(context.Background(), state.DetectionResult{
		WorkerID:      "worker-a",
		FailureType:   state.FailureGPUOverheat,
		Severity:      state.SeverityCritical,
		Reason:        "sustained overheat",
		ObservedAt:    ts,
		CorrelationID: "corr-ok",
	})
	if err != nil || !opened {
		t.Fatalf("expected opened incident, opened=%v err=%v", opened, err)
	}
	if inc.State != state.WorkerReportRequested {
		t.Fatalf("unexpected final state %s", inc.State)
	}

	events := pub.Events()
	if got := len(events); got != 4 {
		t.Fatalf("expected 4 events, got %d", got)
	}

	// Verify correct topic ordering.
	expectedTopics := []string{
		TopicIncidentDetected,
		TopicDiagnosticsRequested,
		TopicDiagnosticsCollected,
		TopicReportRequested,
	}
	for i, expected := range expectedTopics {
		if events[i].Topic != expected {
			t.Errorf("event[%d]: expected topic %s, got %s", i, expected, events[i].Topic)
		}
	}

	// Verify the correlation_id is preserved across all events.
	for i, ev := range events {
		if ev.Envelope.CorrelationID != "corr-ok" {
			t.Errorf("event[%d]: expected correlation_id=corr-ok, got %s", i, ev.Envelope.CorrelationID)
		}
	}
	if store.AcquireLockCalls() == 0 {
		t.Fatalf("expected AcquireFSMLock to be called")
	}
}

func TestValidTransitionMatrix(t *testing.T) {
	cases := []struct {
		from  state.WorkerHealthState
		to    state.WorkerHealthState
		valid bool
	}{
		{state.WorkerHealthy, state.WorkerSuspected, true},
		{state.WorkerSuspected, state.WorkerDiagnosticsTriggered, true},
		{state.WorkerSuspected, state.WorkerResolved, true},
		{state.WorkerDiagnosticsTriggered, state.WorkerDiagnosticsCollected, true},
		{state.WorkerDiagnosticsCollected, state.WorkerReportRequested, true},
		{state.WorkerReportRequested, state.WorkerReportGenerated, true},
		{state.WorkerReportGenerated, state.WorkerDeliveryInProgress, true},
		{state.WorkerDeliveryInProgress, state.WorkerDelivered, true},
		{state.WorkerDeliveryInProgress, state.WorkerDeliveryFailed, true},
		{state.WorkerDelivered, state.WorkerResolved, true},
		{state.WorkerDeliveryFailed, state.WorkerResolved, true},
		// Invalid transitions.
		{state.WorkerHealthy, state.WorkerDelivered, false},
		{state.WorkerSuspected, state.WorkerDelivered, false},
		{state.WorkerResolved, state.WorkerHealthy, false},
		{state.WorkerDelivered, state.WorkerDeliveryFailed, false},
	}
	for _, tc := range cases {
		result := ValidTransition(tc.from, tc.to)
		if result != tc.valid {
			t.Errorf("ValidTransition(%s, %s) = %v, want %v", tc.from, tc.to, result, tc.valid)
		}
	}
}

func TestHandleDetection_MissedHeartbeatReason(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	manager := NewManager(store, pub, okDiagnostics{}, "cp-test", time.Minute)
	ctx := context.Background()

	_, opened, err := manager.HandleDetection(ctx, state.DetectionResult{
		WorkerID:      "worker-hb-reason",
		FailureType:   state.FailureMissedHeartbeat,
		Severity:      state.SeverityCritical,
		Reason:        "deadline expired",
		ObservedAt:    time.Now().UTC(),
		CorrelationID: "corr-hb",
	})

	if err != nil || !opened {
		t.Fatalf("expected detection to succeed, got opened=%v err=%v", opened, err)
	}

	events := pub.Events()
	if len(events) < 1 {
		t.Fatalf("expected events published")
	}

	detectedEvent := events[0]
	if detectedEvent.Topic != TopicIncidentDetected {
		t.Fatalf("expected first event to be %s, got %s", TopicIncidentDetected, detectedEvent.Topic)
	}

	reason, ok := detectedEvent.Envelope.Payload["reason"].(string)
	if !ok || reason != "Node failure suspected due to missed heartbeat min-heap expiry" {
		t.Fatalf("unexpected reason in payload: %v", detectedEvent.Envelope.Payload["reason"])
	}
}

func TestHandleDetection_IgnoresOnActiveFSM(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	manager := NewManager(store, pub, okDiagnostics{}, "cp-test", time.Minute)

	// Pre-seed the store with an active incident (WorkerDelivered)
	err := store.SetWorkerState(context.Background(), membership.WorkerState{
		WorkerID:      "worker-loop",
		ErrorType:     string(state.FailureLatencySpike),
		IncidentID:    "inc_1234",
		CurrentState:  string(state.WorkerDelivered),
		CorrelationID: "corr-1",
		UpdatedAt:     time.Now(),
	}, "", 0, 0)
	if err != nil {
		t.Fatalf("failed to seed store: %v", err)
	}

	// Incoming telemetry for the same worker and error type
	ts := time.Now().UTC()
	inc, opened, err := manager.HandleDetection(context.Background(), state.DetectionResult{
		WorkerID:      "worker-loop",
		FailureType:   state.FailureLatencySpike,
		Severity:      state.SeverityCritical,
		Reason:        "latency is too high",
		ObservedAt:    ts,
		CorrelationID: "corr-2",
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if opened {
		t.Fatalf("expected HandleDetection to ignore the failure and return opened=false when FSM is actively in DELIVERED state")
	}

	if inc.IncidentID != "" {
		t.Fatalf("expected empty incident returned, got %v", inc)
	}

	if len(pub.Events()) > 0 {
		t.Fatalf("expected 0 events published because the failure should be ignored, got %d", len(pub.Events()))
	}
}

// resolvesOnSuspect acts like an operator resolving the FSM right after it enters SUSPECTED.
type resolvesOnSuspect struct {
	*testutil.MockStore
}

func (s resolvesOnSuspect) SetWorkerState(ctx context.Context, st membership.WorkerState, topic string, partition int, offset int64) error {
	if err := s.MockStore.SetWorkerState(ctx, st, topic, partition, offset); err != nil {
		return err
	}
	if st.CurrentState == string(state.WorkerSuspected) {
		st.CurrentState = string(state.WorkerResolved)
		return s.MockStore.SetWorkerState(ctx, st, "", 0, 0)
	}
	return nil
}

func TestHandleDetection_StopsWhenFSMMarkedCorruptMidFlow(t *testing.T) {
	store := resolvesOnSuspect{testutil.NewMockStore()}
	pub := &testutil.MockPublisher{}
	manager := NewManager(store, pub, okDiagnostics{}, "cp-test", time.Minute)
	ctx := context.Background()

	inc, opened, err := manager.HandleDetection(ctx, state.DetectionResult{
		WorkerID:      "worker-mid",
		FailureType:   state.FailureGPUOverheat,
		Severity:      state.SeverityCritical,
		Reason:        "sustained overheat",
		ObservedAt:    time.Now().UTC(),
		CorrelationID: "corr-mid",
	})
	if err != nil {
		t.Fatalf("corrupt FSM is already recorded, expected nil error, got %v", err)
	}
	if opened || inc.IncidentID != "" {
		t.Fatalf("expected no incident, opened=%v inc=%v", opened, inc)
	}

	marker, _ := store.GetDLQMarker(ctx, "worker-mid", string(state.FailureGPUOverheat))
	if marker == "" {
		t.Fatal("expected a corrupt marker")
	}

	dlq := 0
	for _, ev := range pub.Events() {
		if ev.Topic == TopicReportRequested {
			t.Fatal("report.requested published after the FSM went corrupt")
		}
		if ev.Topic == TopicCorruptFSMDLQ && ev.Envelope.EventType == "aegis.cp.fsm_illegal_transition" {
			dlq++
		}
	}
	if dlq != 1 {
		t.Fatalf("expected 1 illegal transition alert, got %d", dlq)
	}
}
