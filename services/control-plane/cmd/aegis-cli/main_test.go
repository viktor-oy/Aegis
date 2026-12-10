package main

import (
	"context"
	"errors"
	"github.com/aegis/aegis/services/control-plane/internal/testutil"
	"strings"
	"testing"
	"time"

	"github.com/aegis/aegis/services/control-plane/internal/incident"
	"github.com/aegis/aegis/services/control-plane/internal/membership"
	"github.com/aegis/aegis/services/control-plane/internal/state"
)

func TestRunResolve_DefaultResolve(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	ctx := context.Background()
	now := time.Now().UTC()

	_ = store.SetWorkerState(ctx, membership.WorkerState{
		WorkerID:     "worker-10",
		ErrorType:    string(state.FailureECCBurst),
		IncidentID:   "inc-100",
		CurrentState: string(state.WorkerDelivered),
	}, "", 0, 0)

	err := RunResolve(ctx, store, pub, "worker-10", string(state.FailureECCBurst), false, false, "", now)
	if err != nil {
		t.Fatalf("RunResolve failed: %v", err)
	}

	st, _ := store.GetWorkerState(ctx, "worker-10", string(state.FailureECCBurst))
	if st == nil || st.CurrentState != string(state.WorkerResolved) {
		t.Fatalf("expected state RESOLVED, got %+v", st)
	}

	m, _ := store.GetDLQMarker(ctx, "worker-10", string(state.FailureECCBurst))
	if m != "" {
		t.Fatalf("expected DLQ marker to be cleared, got %s", m)
	}

	events := pub.Events()
	if len(events) != 0 {
		t.Fatalf("expected 0 events on normal resolve, got %d", len(events))
	}
}

func TestRunResolve_FixCorruptFSM(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	ctx := context.Background()
	now := time.Now().UTC()

	_ = store.SetWorkerState(ctx, membership.WorkerState{
		WorkerID:     "worker-20",
		ErrorType:    string(state.FailureGPUOverheat),
		IncidentID:   "inc-200",
		CurrentState: string(state.WorkerSuspected),
	}, "", 0, 0)
	_ = store.SetDLQMarker(ctx, "worker-20", string(state.FailureGPUOverheat), "corrupt fsm marker")

	err := RunResolve(ctx, store, pub, "worker-20", string(state.FailureGPUOverheat), true, false, "", now)
	if err != nil {
		t.Fatalf("RunResolve failed: %v", err)
	}

	st, _ := store.GetWorkerState(ctx, "worker-20", string(state.FailureGPUOverheat))
	if st == nil || st.CurrentState != string(state.WorkerHealthy) {
		t.Fatalf("expected state HEALTHY with --fix-corrupt-fsm, got %+v", st)
	}

	m, _ := store.GetDLQMarker(ctx, "worker-20", string(state.FailureGPUOverheat))
	if m != "" {
		t.Fatalf("expected DLQ marker to be cleared")
	}

	key := "worker-20:" + string(state.FailureGPUOverheat)
	events := pub.Events()
	if len(events) != 2 {
		t.Fatalf("expected a tombstone and a repair audit, got %v", events)
	}
	if !events[0].Tombstone || events[0].Topic != incident.TopicCorruptFSMDLQ || events[0].Key != key {
		t.Fatalf("expected a tombstone for %q on the DLQ, got %+v", key, events[0])
	}
	audit := events[1]
	if audit.Tombstone || audit.Topic != incident.TopicFSMAlerts || audit.Key != key || audit.Envelope.EventType != "aegis.cp.corrupt-fsm.repair" {
		t.Fatalf("expected a repair audit keyed %q on the alerts topic, got %+v", key, audit)
	}
	if audit.Envelope.Payload["evidence"] != "corrupt fsm marker" {
		t.Fatalf("expected the cleared marker in the audit, got %v", audit.Envelope.Payload)
	}
}

func TestRunResolve_ForceClearingMarkerTombstones(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	ctx := context.Background()

	_ = store.SetWorkerState(ctx, membership.WorkerState{
		WorkerID:     "worker-21",
		ErrorType:    string(state.FailureECCBurst),
		IncidentID:   "inc-210",
		CurrentState: string(state.WorkerReportRequested),
	}, "", 0, 0)
	_ = store.SetDLQMarker(ctx, "worker-21", string(state.FailureECCBurst), "illegal transition")

	// --force without --fix-corrupt-fsm still clears the marker, so the DLQ record has to go too
	if err := RunResolve(ctx, store, pub, "worker-21", string(state.FailureECCBurst), false, true, "", time.Now().UTC()); err != nil {
		t.Fatalf("RunResolve failed: %v", err)
	}

	events := pub.Events()
	if len(events) != 2 || !events[0].Tombstone || events[1].Envelope.EventType != "aegis.cp.corrupt-fsm.repair" {
		t.Fatalf("expected a tombstone and a repair audit, got %v", events)
	}
}

func TestRunResolve_FixCorruptFSM_PublishFailure(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{Err: errors.New("kafka down")}
	ctx := context.Background()

	_ = store.SetWorkerState(ctx, membership.WorkerState{
		WorkerID:     "worker-22",
		ErrorType:    string(state.FailureGPUOverheat),
		IncidentID:   "inc-220",
		CurrentState: string(state.WorkerSuspected),
	}, "", 0, 0)
	_ = store.SetDLQMarker(ctx, "worker-22", string(state.FailureGPUOverheat), "corrupt fsm marker")

	err := RunResolve(ctx, store, pub, "worker-22", string(state.FailureGPUOverheat), true, false, "", time.Now().UTC())
	if err == nil || !strings.Contains(err.Error(), "repaired in etcd") {
		t.Fatalf("expected the publish failure to be reported, got %v", err)
	}

	// etcd is still repaired; only the kafka side failed
	st, _ := store.GetWorkerState(ctx, "worker-22", string(state.FailureGPUOverheat))
	if st == nil || st.CurrentState != string(state.WorkerHealthy) {
		t.Fatalf("expected state HEALTHY, got %+v", st)
	}
}

func TestRunResolve_ForceOverride(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	ctx := context.Background()
	now := time.Now().UTC()

	_ = store.SetWorkerState(ctx, membership.WorkerState{
		WorkerID:     "worker-30",
		ErrorType:    string(state.FailureECCBurst),
		IncidentID:   "inc-300",
		CurrentState: string(state.WorkerDeliveryFailed),
	}, "", 0, 0)

	err := RunResolve(ctx, store, pub, "worker-30", string(state.FailureECCBurst), false, true, "", now)
	if err != nil {
		t.Fatalf("expected --force to succeed, got %v", err)
	}

	st, _ := store.GetWorkerState(ctx, "worker-30", string(state.FailureECCBurst))
	if st == nil || st.CurrentState != string(state.WorkerResolved) {
		t.Fatalf("expected state RESOLVED, got %+v", st)
	}
}

func TestRunResolve_IllegalTransitionWithoutForce(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	ctx := context.Background()
	now := time.Now().UTC()

	_ = store.SetWorkerState(ctx, membership.WorkerState{
		WorkerID:     "worker-40",
		ErrorType:    string(state.FailureECCBurst),
		IncidentID:   "inc-400",
		CurrentState: string(state.WorkerReportGenerated),
	}, "", 0, 0)

	err := RunResolve(ctx, store, pub, "worker-40", string(state.FailureECCBurst), false, false, "", now)
	if err == nil {
		t.Fatalf("expected illegal transition error when not using --force or --fix-corrupt-fsm, got nil")
	}
}

func TestRunResolve_FixCorruptFSM_NoExistingState(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	ctx := context.Background()
	now := time.Now().UTC()

	// Do not seed any worker state.

	err := RunResolve(ctx, store, pub, "worker-50", string(state.FailureECCBurst), true, false, "", now)
	if err == nil || err.Error() != "cannot resolve: no existing FSM state found for this worker" {
		t.Fatalf("expected error 'cannot resolve: no existing FSM state found for this worker', got %v", err)
	}
}

func TestRunResolve_ForceOverride_WithState(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	ctx := context.Background()
	now := time.Now().UTC()

	_ = store.SetWorkerState(ctx, membership.WorkerState{
		WorkerID:     "worker-60",
		ErrorType:    string(state.FailureECCBurst),
		IncidentID:   "inc-600",
		CurrentState: string(state.WorkerReportGenerated),
	}, "", 0, 0)

	err := RunResolve(ctx, store, pub, "worker-60", string(state.FailureECCBurst), false, true, "SUSPECTED", now)
	if err != nil {
		t.Fatalf("expected --force with --state to succeed, got %v", err)
	}

	st, _ := store.GetWorkerState(ctx, "worker-60", string(state.FailureECCBurst))
	if st == nil || st.CurrentState != string(state.WorkerSuspected) {
		t.Fatalf("expected state SUSPECTED, got %+v", st)
	}
}

func TestRunResolve_AlreadyResolved_NoOp(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	ctx := context.Background()
	now := time.Now().UTC()

	_ = store.SetWorkerState(ctx, membership.WorkerState{
		WorkerID:     "worker-70",
		ErrorType:    string(state.FailureECCBurst),
		IncidentID:   "inc-700",
		CurrentState: string(state.WorkerResolved),
	}, "", 0, 0)

	err := RunResolve(ctx, store, pub, "worker-70", string(state.FailureECCBurst), false, false, "", now)
	if err == nil || err.Error() != "cannot resolve: FSM is already in state RESOLVED" {
		t.Fatalf("expected error 'cannot resolve: FSM is already in state RESOLVED', got %v", err)
	}
}
