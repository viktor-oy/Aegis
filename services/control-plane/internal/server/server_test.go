package server

import (
	"context"
	"errors"
	"fmt"
	"github.com/aegis/aegis/services/control-plane/internal/testutil"
	"strings"
	"testing"
	"time"

	aegisv1 "github.com/aegis/aegis/gen/go/aegis/v1"
	"github.com/aegis/aegis/services/control-plane/internal/hashring"
	"github.com/aegis/aegis/services/control-plane/internal/incident"
	"github.com/aegis/aegis/services/control-plane/internal/state"
	"google.golang.org/protobuf/proto"
)

type staticRing struct {
	member hashring.Member
}

func (r staticRing) Owner(string) (hashring.Member, bool) { return r.member, true }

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

func TestOwnerRedirect(t *testing.T) {
	cp := New("cp-a", "a:50051", staticRing{member: hashring.Member{ID: "cp-b", Address: "b:50051"}}, nil, 1, time.Second)
	directive, err := cp.Ingest(context.Background(), state.TelemetrySample{WorkerID: "worker-a"})
	if err != nil {
		t.Fatal(err)
	}
	if directive.Type != "redirect" || directive.OwnerHint != "b:50051" {
		t.Fatalf("unexpected directive %#v", directive)
	}
}

func TestResourceExhausted(t *testing.T) {
	store := testutil.NewMockStore()
	manager := incident.NewManager(store, &testutil.MockPublisher{}, okDiagnostics{}, "cp-a", time.Minute)
	cp := New("cp-a", "a:50051", staticRing{member: hashring.Member{ID: "cp-a", Address: "a:50051"}}, manager, 1, time.Second)
	sample := state.TelemetrySample{WorkerID: "worker-a", Timestamp: time.Now(), ReceivedAt: time.Now(), ModelServerHealthy: ptr(true)}
	if _, err := cp.Ingest(context.Background(), sample); err != nil {
		t.Fatal(err)
	}
	if _, err := cp.Ingest(context.Background(), sample); err != ErrResourceExhausted {
		t.Fatalf("expected resource exhausted, got %v", err)
	}
}

func TestAcceptedDirective(t *testing.T) {
	store := testutil.NewMockStore()
	manager := incident.NewManager(store, &testutil.MockPublisher{}, okDiagnostics{}, "cp-a", time.Minute)
	cp := New("cp-a", "a:50051", staticRing{member: hashring.Member{ID: "cp-a", Address: "a:50051"}}, manager, 64, time.Second)
	sample := state.TelemetrySample{
		WorkerID:           "worker-a",
		Timestamp:          time.Now(),
		ModelServerHealthy: ptr(true),
		CorrelationID:      "corr-test",
	}
	directive, err := cp.Ingest(context.Background(), sample)
	if err != nil {
		t.Fatal(err)
	}
	if directive.Type != "accepted" {
		t.Fatalf("expected accepted, got %s", directive.Type)
	}
	if directive.CorrelationID != "corr-test" {
		t.Fatalf("expected correlation_id=corr-test, got %s", directive.CorrelationID)
	}
}

func TestQueueDepth(t *testing.T) {
	store := testutil.NewMockStore()
	manager := incident.NewManager(store, &testutil.MockPublisher{}, okDiagnostics{}, "cp-a", time.Minute)
	cp := New("cp-a", "a:50051", staticRing{member: hashring.Member{ID: "cp-a", Address: "a:50051"}}, manager, 64, time.Second)

	if cp.QueueDepth() != 0 {
		t.Fatalf("expected queue depth 0, got %d", cp.QueueDepth())
	}

	sample := state.TelemetrySample{WorkerID: "worker-a", Timestamp: time.Now(), ReceivedAt: time.Now(), ModelServerHealthy: ptr(true)}
	if _, err := cp.Ingest(context.Background(), sample); err != nil {
		t.Fatal(err)
	}

	if cp.QueueDepth() != 1 {
		t.Fatalf("expected queue depth 1, got %d", cp.QueueDepth())
	}
}

func TestProcessOneDrainsQueue(t *testing.T) {
	store := testutil.NewMockStore()
	manager := incident.NewManager(store, &testutil.MockPublisher{}, okDiagnostics{}, "cp-a", time.Minute)
	cp := New("cp-a", "a:50051", staticRing{member: hashring.Member{ID: "cp-a", Address: "a:50051"}}, manager, 64, time.Second)

	sample := state.TelemetrySample{WorkerID: "worker-a", Timestamp: time.Now(), ReceivedAt: time.Now(), ModelServerHealthy: ptr(true)}
	if _, err := cp.Ingest(context.Background(), sample); err != nil {
		t.Fatal(err)
	}

	processed, err := cp.ProcessOne(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !processed {
		t.Fatal("expected to process one item")
	}
	if cp.QueueDepth() != 0 {
		t.Fatalf("expected queue depth 0 after processing, got %d", cp.QueueDepth())
	}
}

func TestProcessOneEmptyQueue(t *testing.T) {
	store := testutil.NewMockStore()
	manager := incident.NewManager(store, &testutil.MockPublisher{}, okDiagnostics{}, "cp-a", time.Minute)
	cp := New("cp-a", "a:50051", staticRing{member: hashring.Member{ID: "cp-a", Address: "a:50051"}}, manager, 64, time.Second)

	processed, err := cp.ProcessOne(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if processed {
		t.Fatal("expected nothing to process from empty queue")
	}
}

// Unit tests for gRPC type conversion functions.

func TestTelemetryFromProto(t *testing.T) {
	ts := time.Date(2026, 3, 10, 14, 0, 0, 0, time.UTC)
	msg := &aegisv1.AgentTelemetry{
		WorkerId:           "worker-1",
		Timestamp:          ts.Format(time.RFC3339Nano),
		GpuUtilization:     0.75,
		VramUsedBytes:      8000000000,
		VramTotalBytes:     16000000000,
		TemperatureCelsius: 72.5,
		PowerWatts:         250.0,
		EccErrorCount:      3,
		InferenceLatencyMs: proto.Float64(45.2),
		LocalQueueDepth:    proto.Uint64(12),
		ModelServerHealthy: proto.Bool(true),
		SyntheticFailure:   "normal",
		CorrelationId:      "corr-42",
	}

	sample := telemetryFromProto(msg)

	if sample.WorkerID != "worker-1" {
		t.Errorf("WorkerID: got %s, want worker-1", sample.WorkerID)
	}
	if !sample.Timestamp.Equal(ts) {
		t.Errorf("Timestamp: got %v, want %v", sample.Timestamp, ts)
	}
	if sample.GPUUtilization != 0.75 {
		t.Errorf("GPUUtilization: got %f, want 0.75", sample.GPUUtilization)
	}
	if sample.VRAMUsedBytes != 8000000000 {
		t.Errorf("VRAMUsedBytes: got %d, want 8000000000", sample.VRAMUsedBytes)
	}
	if sample.VRAMTotalBytes != 16000000000 {
		t.Errorf("VRAMTotalBytes: got %d, want 16000000000", sample.VRAMTotalBytes)
	}
	if sample.TemperatureCelsius != 72.5 {
		t.Errorf("TemperatureCelsius: got %f, want 72.5", sample.TemperatureCelsius)
	}
	if sample.PowerWatts != 250.0 {
		t.Errorf("PowerWatts: got %f, want 250.0", sample.PowerWatts)
	}
	if sample.ECCErrorCount != 3 {
		t.Errorf("ECCErrorCount: got %d, want 3", sample.ECCErrorCount)
	}
	if sample.InferenceLatencyMS == nil || *sample.InferenceLatencyMS != 45.2 {
		t.Errorf("InferenceLatencyMS: got %v, want 45.2", sample.InferenceLatencyMS)
	}
	if sample.LocalQueueDepth == nil || *sample.LocalQueueDepth != 12 {
		t.Errorf("LocalQueueDepth: got %v, want 12", sample.LocalQueueDepth)
	}
	if sample.ModelServerHealthy == nil || !*sample.ModelServerHealthy {
		t.Error("ModelServerHealthy: want true")
	}
	if sample.SyntheticFailureFlag != "normal" {
		t.Errorf("SyntheticFailureFlag: got %s, want normal", sample.SyntheticFailureFlag)
	}
	if sample.CorrelationID != "corr-42" {
		t.Errorf("CorrelationID: got %s, want corr-42", sample.CorrelationID)
	}
}

func TestTelemetryFromProtoInvalidTimestampUsesNow(t *testing.T) {
	msg := &aegisv1.AgentTelemetry{
		WorkerId:           "worker-1",
		Timestamp:          "not-a-timestamp",
		ModelServerHealthy: proto.Bool(true),
	}
	before := time.Now().Add(-time.Second)
	sample := telemetryFromProto(msg)
	after := time.Now().Add(time.Second)

	if sample.Timestamp.Before(before) || sample.Timestamp.After(after) {
		t.Errorf("expected timestamp near now, got %v", sample.Timestamp)
	}
}

func TestDirectiveToProto(t *testing.T) {
	d := Directive{
		Type:          "redirect",
		OwnerHint:     "cp-b:50051",
		Message:       "owned by another CP",
		CorrelationID: "corr-99",
	}
	pb := directiveToProto(d)
	if pb.DirectiveType != "redirect" {
		t.Errorf("DirectiveType: got %s, want redirect", pb.DirectiveType)
	}
	if pb.OwnerHint != "cp-b:50051" {
		t.Errorf("OwnerHint: got %s, want cp-b:50051", pb.OwnerHint)
	}
	if pb.Message != "owned by another CP" {
		t.Errorf("Message: got %s", pb.Message)
	}
	if pb.CorrelationId != "corr-99" {
		t.Errorf("CorrelationId: got %s, want corr-99", pb.CorrelationId)
	}
}

func TestAddAndEvaluateClearsWindow(t *testing.T) {
	store := testutil.NewMockStore()
	manager := incident.NewManager(store, &testutil.MockPublisher{}, okDiagnostics{}, "cp-a", time.Minute)
	cp := New("cp-a", "a:50051", staticRing{member: hashring.Member{ID: "cp-a", Address: "a:50051"}}, manager, 10, time.Second)

	workerID := "worker-test-clear"

	baseTime := time.Now()
	// Add 3 high temp samples to trigger overheat detection (SustainedSampleCount is 3 by default).
	for i := 0; i < 3; i++ {
		ts := baseTime.Add(time.Duration(i) * time.Second)
		sample := state.TelemetrySample{WorkerID: workerID, Timestamp: ts, ReceivedAt: ts, TemperatureCelsius: 90, ModelServerHealthy: ptr(true)}
		_, detected, _ := cp.addAndEvaluate(sample)
		if i < 2 && detected {
			t.Fatalf("unexpected detection at sample %d", i)
		}
		if i == 2 && !detected {
			t.Fatal("expected overheat detection at sample 2")
		}
	}

	// Because sample 2 triggered detection, the sliding window must be explicitly cleared.
	// If it is cleared correctly, the next high temp sample will be treated as the FIRST sample of a new window,
	// and will therefore NOT trigger an immediate detection.
	ts4 := baseTime.Add(3 * time.Second)
	sample := state.TelemetrySample{WorkerID: workerID, Timestamp: ts4, ReceivedAt: ts4, TemperatureCelsius: 90, ModelServerHealthy: ptr(true)}
	_, detected, _ := cp.addAndEvaluate(sample)
	if detected {
		t.Fatal("window was not cleared: 4th sample triggered detection immediately instead of waiting for a new sustained period")
	}
}

func ptr[T any](v T) *T { return &v }

func TestTelemetryFromProtoLeavesAbsentModelServerSignalsNil(t *testing.T) {
	sample := telemetryFromProto(&aegisv1.AgentTelemetry{WorkerId: "ns--agent-1"})
	if sample.ModelServerHealthy != nil || sample.InferenceLatencyMS != nil || sample.LocalQueueDepth != nil {
		t.Fatalf("absent optional fields must stay nil: %#v", sample)
	}
}

func TestTelemetryFromProtoMapsIdentityAndGPUs(t *testing.T) {
	msg := &aegisv1.AgentTelemetry{
		WorkerId: "aegis-system--aegis-agent-x7k2p",
		NodeId:   "gpu-node-3",
		Gpus: []*aegisv1.GpuDeviceTelemetry{{
			Index:                  1,
			Uuid:                   "GPU-1111",
			PciBusId:               "00000000:3B:00.0",
			Name:                   "NVIDIA H100 80GB HBM3",
			Health:                 aegisv1.GpuHealth_GPU_HEALTH_LOST,
			MigDevices:             []*aegisv1.MigDevice{{Index: 0, Uuid: "MIG-aaaa", GpuInstanceId: 7, ComputeInstanceId: 0, Profile: "1g.10gb"}},
			MemoryUsedBytes:        70,
			MemoryTotalBytes:       80,
			EccUncorrectedVolatile: 4,
			RemapFailure:           true,
			Xids:                   []uint32{79},
		}},
	}
	sample := telemetryFromProto(msg)
	if sample.NodeID != "gpu-node-3" || len(sample.GPUs) != 1 {
		t.Fatalf("identity/gpus not mapped: %#v", sample)
	}
	g := sample.GPUs[0]
	if g.UUID != "GPU-1111" || g.Index != 1 || g.PCIBusID != "00000000:3B:00.0" || g.Health != state.GPUHealthLost ||
		g.ECCUncorrected != 4 || !g.RemapFailure || len(g.XIDs) != 1 || g.XIDs[0] != 79 {
		t.Fatalf("gpu not mapped: %#v", g)
	}
	if len(g.MIGDevices) != 1 || g.MIGDevices[0].UUID != "MIG-aaaa" || g.MIGDevices[0].GPUInstanceID != 7 || g.MIGDevices[0].Profile != "1g.10gb" {
		t.Fatalf("mig devices not mapped: %#v", g.MIGDevices)
	}
}

// ExpireHeartbeats used to read cp.ring without the lock that UpdateRing writes it under.
// Run with -race.
func TestExpireHeartbeatsReadsRingUnderLock(t *testing.T) {
	other := staticRing{member: hashring.Member{ID: "cp-b", Address: "b:50051"}}
	cp := New("cp-a", "a:50051", other, nil, 1, time.Millisecond)
	past := time.Now().Add(-time.Hour)
	for i := 0; i < 50; i++ {
		cp.tracker.Observe(fmt.Sprintf("worker-%d", i), past)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 200; i++ {
			cp.UpdateRing(other)
		}
	}()
	for i := 0; i < 200; i++ {
		// Owned by cp-b, so the expiry is skipped and the nil manager is never touched.
		if err := cp.ExpireHeartbeats(context.Background(), time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	<-done
}

func TestGracefulShutdownRetiresWorkerWithoutMissedHeartbeat(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	manager := incident.NewManager(store, pub, okDiagnostics{}, "cp-a", time.Minute)
	cp := New("cp-a", "a:50051", staticRing{member: hashring.Member{ID: "cp-a", Address: "a:50051"}}, manager, 8, time.Second)

	now := time.Now()
	stale := state.TelemetrySample{WorkerID: "ns--pod-a", Timestamp: now, ReceivedAt: now}
	bye := state.TelemetrySample{WorkerID: "ns--pod-a", Timestamp: now.Add(time.Second), ReceivedAt: now.Add(time.Second), ShuttingDown: true}
	for _, s := range []state.TelemetrySample{bye, stale} { // the stale one arrives late
		if _, err := cp.Ingest(context.Background(), s); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		if _, err := cp.ProcessOne(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if err := cp.ExpireHeartbeats(context.Background(), now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if n := len(pub.Events()); n != 0 {
		t.Fatalf("graceful shutdown must not produce incidents, got %d events", n)
	}
	cp.mu.Lock()
	_, kept := cp.windows["ns--pod-a"]
	cp.mu.Unlock()
	if kept {
		t.Fatal("window should be dropped for a retired worker")
	}
}

func TestDetectionPayloadCarriesGPUContextAndArtifacts(t *testing.T) {
	store := testutil.NewMockStore()
	pub := &testutil.MockPublisher{}
	manager := incident.NewManager(store, pub, okDiagnostics{}, "cp-a", time.Minute)
	cp := New("cp-a", "a:50051", staticRing{member: hashring.Member{ID: "cp-a", Address: "a:50051"}}, manager, 8, time.Second)

	now := time.Now()
	lost := state.GPUSample{Index: 1, UUID: "GPU-b", Health: state.GPUHealthLost}
	s := state.TelemetrySample{
		WorkerID: "ns--pod-a", NodeID: "gpu-node-7", Timestamp: now, ReceivedAt: now,
		GPUs:      []state.GPUSample{{Index: 0, UUID: "GPU-a", Health: state.GPUHealthOK}, lost},
		Artifacts: []state.Artifact{{Kind: "XID_LOG", Content: "XID 79: GPU has fallen off the bus"}},
	}
	if _, err := cp.Ingest(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	if _, err := cp.ProcessOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	events := pub.Events()
	if len(events) != 4 {
		t.Fatalf("expected the full incident flow, got %d events", len(events))
	}
	detected, requested := events[0].Envelope.Payload, events[3].Envelope.Payload
	if detected["node_id"] != "gpu-node-7" || detected["failure_type"] != string(state.FailureGPULost) {
		t.Fatalf("incident.detected lacks identity: %#v", detected)
	}
	if ref, _ := detected["gpu"].(*state.GPURef); ref == nil || ref.UUID != "GPU-b" {
		t.Fatalf("incident.detected lacks the GPU: %#v", detected["gpu"])
	}
	if _, ok := detected["artifacts"]; ok {
		t.Fatal("incident.detected should stay small (no artifacts)")
	}
	if arts, _ := requested["artifacts"].([]state.Artifact); len(arts) != 1 || arts[0].Kind != "XID_LOG" {
		t.Fatalf("report.requested must carry the artifacts: %#v", requested["artifacts"])
	}
}

// lockFailsFor makes AcquireFSMLock error for one worker, like an Etcd hiccup.
type lockFailsFor struct {
	*testutil.MockStore
	workerID string
}

func (s lockFailsFor) AcquireFSMLock(ctx context.Context, workerID, errorType, incidentID string, ttl time.Duration) (bool, error) {
	if workerID == s.workerID {
		return false, errors.New("etcd unavailable")
	}
	return s.MockStore.AcquireFSMLock(ctx, workerID, errorType, incidentID, ttl)
}

func TestExpireHeartbeatsContinuesAfterAFailedWorker(t *testing.T) {
	store := lockFailsFor{MockStore: testutil.NewMockStore(), workerID: "worker-a"}
	pub := &testutil.MockPublisher{}
	manager := incident.NewManager(store, pub, okDiagnostics{}, "cp-a", time.Minute)
	cp := New("cp-a", "a:50051", staticRing{member: hashring.Member{ID: "cp-a", Address: "a:50051"}}, manager, 8, time.Second)

	past := time.Now().Add(-time.Hour)
	cp.tracker.Observe("worker-a", past) // expires first
	cp.tracker.Observe("worker-b", past.Add(time.Second))

	err := cp.ExpireHeartbeats(context.Background(), time.Now())
	if err == nil || !strings.Contains(err.Error(), "worker-a") {
		t.Fatalf("expected an error naming worker-a, got %v", err)
	}
	if strings.Contains(err.Error(), "worker-b") {
		t.Fatalf("worker-b should not fail: %v", err)
	}

	found := false
	for _, ev := range pub.Events() {
		if ev.Topic == incident.TopicIncidentDetected && ev.Envelope.WorkerID == "worker-b" {
			found = true
		}
	}
	if !found {
		t.Fatal("worker-b never got its missed_heartbeat incident")
	}
}
