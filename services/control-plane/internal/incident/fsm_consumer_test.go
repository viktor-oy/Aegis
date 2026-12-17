package incident

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/aegis/aegis/services/control-plane/internal/testutil"
	"testing"
	"time"

	"github.com/aegis/aegis/services/control-plane/internal/membership"
	"github.com/aegis/aegis/services/control-plane/internal/state"
)

func TestFSMConsumer_ReportGenerated(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	consumer := NewFSMConsumer(store, pub, "cp-test")
	ctx := context.Background()

	_ = store.SetWorkerState(ctx, membership.WorkerState{
		WorkerID:     "worker-1",
		ErrorType:    string(state.FailureECCBurst),
		IncidentID:   "inc_pm_1",
		CurrentState: string(state.WorkerReportRequested),
	}, "", 0, 0)

	env := state.EventEnvelope{
		EventType:  TopicReportGenerated,
		IncidentID: "inc_pm_1",
		WorkerID:   "worker-1",
		Payload: map[string]any{
			"failure_type": string(state.FailureECCBurst),
		},
	}
	data, _ := json.Marshal(env)

	if err := consumer.ConsumeEvent(ctx, TopicReportGenerated, 0, 0, data); err != nil {
		t.Fatalf("ConsumeEvent failed: %v", err)
	}

	st, _ := store.GetWorkerState(ctx, "worker-1", string(state.FailureECCBurst))
	if st == nil || st.CurrentState != string(state.WorkerDeliveryInProgress) {
		t.Fatalf("expected state to be DELIVERY_IN_PROGRESS, got %+v", st)
	}
	if store.AcquireLockCalls() == 0 {
		t.Fatalf("expected AcquireFSMLock to be called")
	}
}

func TestFSMConsumer_DeliveryDelivered(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	consumer := NewFSMConsumer(store, pub, "cp-test")
	ctx := context.Background()

	_ = store.SetWorkerState(ctx, membership.WorkerState{
		WorkerID:     "worker-2",
		ErrorType:    string(state.FailureGPUOverheat),
		IncidentID:   "inc_deliv_2",
		CurrentState: string(state.WorkerDeliveryInProgress),
	}, "", 0, 0)

	payload := map[string]any{
		"incident_id": "inc_deliv_2",
		"sink":        "email",
		"status":      "delivered",
	}
	data, _ := json.Marshal(payload)

	if err := consumer.ConsumeEvent(ctx, TopicDeliveryStatus, 0, 0, data); err != nil {
		t.Fatalf("ConsumeEvent failed: %v", err)
	}

	st, _ := store.GetWorkerState(ctx, "worker-2", string(state.FailureGPUOverheat))
	if st == nil || st.CurrentState != string(state.WorkerDelivered) {
		t.Fatalf("expected state to be DELIVERED, got %+v", st)
	}
	if store.AcquireLockCalls() == 0 {
		t.Fatalf("expected AcquireFSMLock to be called")
	}
}

func TestFSMConsumer_DeliveryDLQ(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	consumer := NewFSMConsumer(store, pub, "cp-test")
	ctx := context.Background()

	_ = store.SetWorkerState(ctx, membership.WorkerState{
		WorkerID:     "worker-3",
		ErrorType:    string(state.FailureVRAMPressure),
		IncidentID:   "inc_dlq_3",
		CurrentState: string(state.WorkerDeliveryInProgress),
	}, "", 0, 0)

	payload := map[string]any{
		"incident_id": "inc_dlq_3",
		"sink":        "file",
		"status":      "dlq",
		"error":       "disk full",
	}
	data, _ := json.Marshal(payload)

	if err := consumer.ConsumeEvent(ctx, TopicDeliveryDLQ, 0, 0, data); err != nil {
		t.Fatalf("ConsumeEvent failed: %v", err)
	}

	st, _ := store.GetWorkerState(ctx, "worker-3", string(state.FailureVRAMPressure))
	if st == nil || st.CurrentState != string(state.WorkerDeliveryFailed) {
		t.Fatalf("expected state to be DELIVERY_FAILED after dlq terminal delivery, got %+v", st)
	}
	if store.AcquireLockCalls() == 0 {
		t.Fatalf("expected AcquireFSMLock to be called")
	}
}

func TestFSMConsumer_IllegalTransitionToDLQ(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	consumer := NewFSMConsumer(store, pub, "cp-test")
	ctx := context.Background()

	_ = store.SetWorkerState(ctx, membership.WorkerState{
		WorkerID:     "worker-4",
		ErrorType:    string(state.FailureECCBurst),
		IncidentID:   "inc_ill_4",
		CurrentState: string(state.WorkerSuspected),
	}, "", 0, 0)

	payload := map[string]any{
		"incident_id": "inc_ill_4",
		"sink":        "email",
		"status":      "delivered",
	}
	data, _ := json.Marshal(payload)

	err := consumer.ConsumeEvent(ctx, TopicDeliveryStatus, 0, 0, data)
	if !errors.Is(err, ErrFSMMarkedCorrupt) {
		t.Fatalf("expected illegal transition error when jumping SUSPECTED -> DELIVERED, got %v", err)
	}

	st, _ := store.GetWorkerState(ctx, "worker-4", string(state.FailureECCBurst))
	if st == nil || st.CurrentState != string(state.WorkerSuspected) {
		t.Fatalf("expected state to remain SUSPECTED untouched, got %+v", st)
	}

	events := pub.Events()
	if len(events) != 1 || events[0].Topic != TopicCorruptFSMDLQ {
		t.Fatalf("expected 1 event published to DLQ, got %v", events)
	}
	if want := "worker-4:" + string(state.FailureECCBurst); events[0].Key != want {
		t.Fatalf("expected DLQ record keyed %q, got %q", want, events[0].Key)
	}
}

func TestFSMConsumer_CorruptMarkerRejectsValidTransitions(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	consumer := NewFSMConsumer(store, pub, "cp-test")
	ctx := context.Background()

	// Inject a DLQ marker signifying this FSM is already corrupt
	_ = store.SetDLQMarker(ctx, "worker-corrupt-1", string(state.FailureLatencySpike), "illegal transition previously occurred")

	// Set current state to REPORT_REQUESTED
	_ = store.SetWorkerState(ctx, membership.WorkerState{
		WorkerID:     "worker-corrupt-1",
		ErrorType:    string(state.FailureLatencySpike),
		IncidentID:   "inc_corrupt_1",
		CurrentState: string(state.WorkerReportRequested),
	}, "", 0, 0)

	// Create a normally VALID transition event: ReportRequested -> ReportGenerated
	env := state.EventEnvelope{
		EventType:     TopicReportGenerated,
		IncidentID:    "inc_corrupt_1",
		WorkerID:      "worker-corrupt-1",
		CorrelationID: "corr-123",
		Payload: map[string]any{
			"failure_type": string(state.FailureLatencySpike),
		},
	}
	data, _ := json.Marshal(env)

	err := consumer.ConsumeEvent(ctx, TopicReportGenerated, 0, 0, data)
	if err != nil {
		t.Fatalf("expected nil error (graceful drop) when processing corrupt FSM, got: %v", err)
	}

	// Verify state was NOT updated (should still be ReportRequested, NOT Generated)
	st, _ := store.GetWorkerState(ctx, "worker-corrupt-1", string(state.FailureLatencySpike))
	if st.CurrentState != string(state.WorkerReportRequested) {
		t.Fatalf("expected state to remain frozen at %s, got %s", state.WorkerReportRequested, st.CurrentState)
	}
}

func TestFSMConsumer_DeferredDelivery_MatchesIncident(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	consumer := NewFSMConsumer(store, pub, "cp-test")
	ctx := context.Background()

	// Setup state
	_ = store.SetWorkerState(ctx, membership.WorkerState{
		WorkerID:     "worker-def-1",
		ErrorType:    string(state.FailureECCBurst),
		IncidentID:   "inc_def_1",
		CurrentState: string(state.WorkerReportRequested),
	}, "", 0, 0)

	// Inject a deferred DELIVERED event matching this incident
	defPayload := map[string]any{
		"incident_id":    "inc_def_1",
		"status":         "delivered",
		"correlation_id": "corr-def",
	}
	defData, _ := json.Marshal(defPayload)
	_ = store.DeferEvent(ctx, "worker-def-1", string(state.FailureECCBurst), TopicDeliveryStatus, defData, 5*time.Minute)

	// Consume REPORT_GENERATED (which triggers the check for deferred delivery)
	env := state.EventEnvelope{
		EventType:     TopicReportGenerated,
		IncidentID:    "inc_def_1",
		WorkerID:      "worker-def-1",
		CorrelationID: "corr-123",
		Payload: map[string]any{
			"failure_type": string(state.FailureECCBurst),
		},
	}
	data, _ := json.Marshal(env)

	if err := consumer.ConsumeEvent(ctx, TopicReportGenerated, 0, 0, data); err != nil {
		t.Fatalf("ConsumeEvent failed: %v", err)
	}

	// Should have fast-forwarded to DELIVERED using the deferred event
	st, _ := store.GetWorkerState(ctx, "worker-def-1", string(state.FailureECCBurst))
	if st.CurrentState != string(state.WorkerDelivered) {
		t.Fatalf("expected state to fast-forward to DELIVERED, got %s", st.CurrentState)
	}
	if store.AcquireLockCalls() == 0 {
		t.Fatalf("expected AcquireFSMLock to be called")
	}
}

func TestFSMConsumer_DeferredDelivery_IgnoresStale(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	consumer := NewFSMConsumer(store, pub, "cp-test")
	ctx := context.Background()

	// Setup state
	_ = store.SetWorkerState(ctx, membership.WorkerState{
		WorkerID:     "worker-def-2",
		ErrorType:    string(state.FailureECCBurst),
		IncidentID:   "inc_def_2_NEW",
		CurrentState: string(state.WorkerReportRequested),
	}, "", 0, 0)

	// Inject a deferred DELIVERED event from an OLD incident
	defPayload := map[string]any{
		"incident_id":    "inc_def_OLD",
		"status":         "delivered",
		"correlation_id": "corr-def-old",
	}
	defData, _ := json.Marshal(defPayload)
	_ = store.DeferEvent(ctx, "worker-def-2", string(state.FailureECCBurst), TopicDeliveryStatus, defData, 5*time.Minute)

	// Consume REPORT_GENERATED for the NEW incident
	env := state.EventEnvelope{
		EventType:     TopicReportGenerated,
		IncidentID:    "inc_def_2_NEW",
		WorkerID:      "worker-def-2",
		CorrelationID: "corr-new",
		Payload: map[string]any{
			"failure_type": string(state.FailureECCBurst),
		},
	}
	data, _ := json.Marshal(env)

	if err := consumer.ConsumeEvent(ctx, TopicReportGenerated, 0, 0, data); err != nil {
		t.Fatalf("ConsumeEvent failed: %v", err)
	}

	// Should ONLY transition to DELIVERY_IN_PROGRESS, NOT fast-forward, because the deferred event is stale
	st, _ := store.GetWorkerState(ctx, "worker-def-2", string(state.FailureECCBurst))
	if st.CurrentState != string(state.WorkerDeliveryInProgress) {
		t.Fatalf("expected state to only progress to DELIVERY_IN_PROGRESS, got %s", st.CurrentState)
	}
	if store.AcquireLockCalls() == 0 {
		t.Fatalf("expected AcquireFSMLock to be called")
	}
}

// The replayed DELIVERED used to be fenced with the report.generated partition/offset
// on the delivery.status key, so it either got rejected or moved an unrelated fence.
func TestFSMConsumer_DeferredDelivery_ReplayIsNotFenced(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	consumer := NewFSMConsumer(store, pub, "cp-test")
	ctx := context.Background()

	_ = store.SetWorkerState(ctx, membership.WorkerState{
		WorkerID:     "worker-def-3",
		ErrorType:    string(state.FailureECCBurst),
		IncidentID:   "inc_def_3",
		CurrentState: string(state.WorkerReportRequested),
	}, "", 0, 0)

	early, _ := json.Marshal(map[string]any{"incident_id": "inc_def_3", "status": "delivered", "correlation_id": "corr-def-3"})
	if err := consumer.ConsumeEvent(ctx, TopicDeliveryStatus, 3, 50, early); err != nil {
		t.Fatalf("early DELIVERED: %v", err)
	}
	if parked, _ := store.GetDeferredEvent(ctx, "worker-def-3", string(state.FailureECCBurst), TopicDeliveryStatus); len(parked) == 0 {
		t.Fatal("expected the early DELIVERED to be parked")
	}

	data, _ := json.Marshal(state.EventEnvelope{
		EventType:     TopicReportGenerated,
		IncidentID:    "inc_def_3",
		WorkerID:      "worker-def-3",
		CorrelationID: "corr-def-3",
		Payload:       map[string]any{"failure_type": string(state.FailureECCBurst)},
	})
	if err := consumer.ConsumeEvent(ctx, TopicReportGenerated, 7, 900, data); err != nil {
		t.Fatalf("report.generated: %v", err)
	}

	st, _ := store.GetWorkerState(ctx, "worker-def-3", string(state.FailureECCBurst))
	if st == nil || st.CurrentState != string(state.WorkerDelivered) {
		t.Fatalf("expected DELIVERED, got %+v", st)
	}
	want := []testutil.FencedWrite{{Topic: TopicReportGenerated, Partition: 7, Offset: 900}}
	if got := store.FencedWrites(); len(got) != 1 || got[0] != want[0] {
		t.Fatalf("expected only the report.generated fence %v, got %v", want, got)
	}
}
