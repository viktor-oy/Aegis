//go:build integration

package server_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	aegisv1 "github.com/aegis/aegis/gen/go/aegis/v1"
	"github.com/aegis/aegis/services/control-plane/internal/membership"
	"github.com/aegis/aegis/services/control-plane/internal/state"
	"github.com/aegis/aegis/services/control-plane/internal/testutil"
	"github.com/aegis/aegis/tests/integration/testutils"
	segmentiokafka "github.com/segmentio/kafka-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var (
	serverFactory *testutil.CPTestClusterFactory
	globalClients []aegisv1.ControlPlaneTelemetryClient
)

func TestMain(m *testing.M) {
	serverFactory = testutil.NewCPTestClusterFactory(
		[]string{"cp-a", "cp-b"},
		testutils.DefaultEtcdUrls,
		testutils.DefaultKafkaBrokers,
		nil,
	)

	// Start the cluster once.
	// The factory internally uses sync.Once. We pass nil for t since it's TestMain.
	globalClients = serverFactory.StartCluster(nil)

	code := m.Run()

	serverFactory.Teardown()
	os.Exit(code)
}

func readExpectedEvents(t *testing.T, brokers []string, workerID string, expectedTopics []string) []state.EventEnvelope {
	t.Helper()
	testutils.LogInfo(t, "📖 Waiting for %d expected events on Kafka for worker %s...", len(expectedTopics), workerID)
	var events []state.EventEnvelope
	for _, topic := range expectedTopics {
		found := make(chan state.EventEnvelope, 1)

		numPartitions := testutils.GetTopicPartitionCount(topic)
		for p := 0; p < numPartitions; p++ {
			go func(partition int) {
				reader := segmentiokafka.NewReader(segmentiokafka.ReaderConfig{
					Brokers:   brokers,
					Topic:     topic,
					Partition: partition,
				})
				_ = reader.SetOffset(segmentiokafka.FirstOffset)
				defer reader.Close()

				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				for {
					m, err := reader.ReadMessage(ctx)
					if err != nil {
						if ctx.Err() != nil {
							return
						}
						time.Sleep(100 * time.Millisecond)
						continue
					}
					var env state.EventEnvelope
					if err := json.Unmarshal(m.Value, &env); err == nil && env.WorkerID == workerID {
						select {
						case found <- env:
						default:
						}
						return
					}
				}
			}(p)
		}

		select {
		case env := <-found:
			events = append(events, env)
		case <-time.After(10 * time.Second):
			t.Fatalf("failed to read expected event from %s: timeout (worker %s)", topic, workerID)
		}
	}
	return events
}

func assertNoEvents(t *testing.T, brokers []string, workerID string, correlationID string, topic string) {
	t.Helper()
	testutils.LogInfo(t, "🛡️ Verifying NO events are published for worker %s with corr_id %s on %s...", workerID, correlationID, topic)
	found := make(chan struct{}, 1)

	numPartitions := testutils.GetTopicPartitionCount(topic)
	for p := 0; p < numPartitions; p++ {
		go func(partition int) {
			reader := segmentiokafka.NewReader(segmentiokafka.ReaderConfig{
				Brokers:   brokers,
				Topic:     topic,
				Partition: partition,
			})
			_ = reader.SetOffset(segmentiokafka.FirstOffset)
			defer reader.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			for {
				m, err := reader.ReadMessage(ctx)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					time.Sleep(100 * time.Millisecond)
					continue
				}
				var env state.EventEnvelope
				// An empty correlationID matches any event for the worker (missed-heartbeat
				// incidents carry a system-generated one).
				if err := json.Unmarshal(m.Value, &env); err == nil && env.WorkerID == workerID && (correlationID == "" || env.CorrelationID == correlationID) {
					select {
					case found <- struct{}{}:
					default:
					}
					return
				}
			}
		}(p)
	}

	select {
	case <-found:
		t.Fatalf("expected no events for worker %s with corr_id %s on %s, but found one", workerID, correlationID, topic)
	case <-time.After(10 * time.Second):
		// Success! No events found within 10 seconds.
	}
}

func TestIntegration_StreamTelemetry_Accepted(t *testing.T) {
	testutils.WipeTestState(t, "etcd")

	client := globalClients[0]

	stream, err := client.StreamTelemetry(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	workerID := testutil.GetWorkerForCP(t, "cp-a", []string{"cp-a", "cp-b"})

	correlationID := "corr-" + fmt.Sprint(time.Now().UnixNano())
	if err := stream.Send(&aegisv1.AgentTelemetry{
		WorkerId:           workerID,
		Timestamp:          time.Now().UTC().Format(time.RFC3339Nano),
		GpuUtilization:     0.5,
		TemperatureCelsius: 60,
		ModelServerHealthy: proto.Bool(true),
		CorrelationId:      correlationID,
	}); err != nil {
		t.Fatal(err)
	}

	resp, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if resp.DirectiveType != "accepted" {
		t.Fatalf("expected accepted, got %s", resp.DirectiveType)
	}
	if resp.CorrelationId != correlationID {
		t.Fatalf("correlation_id(%s) not preserved: got %s", correlationID, resp.CorrelationId)
	}
}

func TestIntegration_StreamTelemetry_Redirect(t *testing.T) {
	testutils.WipeTestState(t, "etcd")

	// Two CP members; worker hashing will route to one of them.
	client := globalClients[0]

	// Try enough workers to find one that hashes to cp-b (a redirect).
	stream, err := client.StreamTelemetry(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	var gotRedirect bool
	for i := 0; i < 100; i++ {
		workerID := "redirect-probe-" + time.Now().Format("150405.000000000") + "-" + string(rune('A'+i%26))
		if err := stream.Send(&aegisv1.AgentTelemetry{
			WorkerId:           workerID,
			Timestamp:          time.Now().UTC().Format(time.RFC3339Nano),
			ModelServerHealthy: proto.Bool(true),
		}); err != nil {
			t.Fatal(err)
		}
		resp, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if resp.DirectiveType == "redirect" {
			gotRedirect = true
			if resp.OwnerHint != "cp-b:50051" {
				t.Fatalf("expected owner hint cp-b:50051, got %s", resp.OwnerHint)
			}
			break
		}
	}
	if !gotRedirect {
		t.Fatal("expected at least one worker to redirect to cp-b")
	}
}

func TestIntegration_StreamTelemetry_ResourceExhausted(t *testing.T) {
	testutils.WipeTestState(t, "etcd")

	client := globalClients[0]
	workerID := testutil.GetWorkerForCP(t, "cp-a", []string{"cp-a", "cp-b"})

	// Since queue size is 256 globally and consumers are multithreaded (NumCPU),
	// a single stream cannot overwhelm the queue. We must use multiple concurrent streams.
	var wg sync.WaitGroup
	numStreams := 50
	errChan := make(chan error, numStreams*200)

	for i := 0; i < numStreams; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			stream, err := client.StreamTelemetry(context.Background())
			if err != nil {
				return
			}
			for j := 0; j < 200; j++ {
				if err := stream.Send(&aegisv1.AgentTelemetry{
					WorkerId:           workerID,
					Timestamp:          time.Now().UTC().Format(time.RFC3339Nano),
					ModelServerHealthy: proto.Bool(true),
				}); err != nil {
					errChan <- err
					break
				}
			}
			// Drain async errors
			for j := 0; j < 200; j++ {
				_, err := stream.Recv()
				if err != nil {
					errChan <- err
					break
				}
			}
		}()
	}

	wg.Wait()
	close(errChan)

	var gotExhausted bool
	for err := range errChan {
		st, ok := status.FromError(err)
		if ok && st.Code() == codes.ResourceExhausted {
			gotExhausted = true
			break
		}
	}

	if !gotExhausted {
		t.Fatal("expected ResourceExhausted error by flooding queue")
	}

	// Drain the queue before finishing the test so we don't break subsequent tests.
	// Since we flooded the queue, the gRPC server is still processing them in the background.
	// We will probe it until it accepts a new message.
	for i := 0; i < 50; i++ {
		drainStream, err := client.StreamTelemetry(context.Background())
		if err == nil {
			err = drainStream.Send(&aegisv1.AgentTelemetry{
				WorkerId:           workerID,
				Timestamp:          time.Now().UTC().Format(time.RFC3339Nano),
				ModelServerHealthy: proto.Bool(true),
			})
			if err == nil {
				resp, rErr := drainStream.Recv()
				if rErr == nil && resp.DirectiveType == "accepted" {
					break
				}
			}
		}
		time.Sleep(100 * time.Millisecond)
	}

	// Give the background workers an extra moment to fully drain the remaining items in the queue
	time.Sleep(500 * time.Millisecond)
}

func TestIntegration_TelemetryProcessing_IncidentDetected(t *testing.T) {
	testutils.WipeTestState(t, "etcd")

	client := globalClients[0]

	stream, err := client.StreamTelemetry(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	workerID := testutil.GetWorkerForCP(t, "cp-a", []string{"cp-a", "cp-b"})

	correlationID := "corr-" + fmt.Sprint(time.Now().UnixNano())
	// Send 3 samples with sustained high temperature (>=85C) to trigger detection.
	for i := 0; i < 3; i++ {
		if err := stream.Send(&aegisv1.AgentTelemetry{
			WorkerId:           workerID,
			Timestamp:          time.Now().UTC().Format(time.RFC3339Nano),
			TemperatureCelsius: 90,
			ModelServerHealthy: proto.Bool(true),
			CorrelationId:      correlationID,
		}); err != nil {
			t.Fatal(err)
		}
		resp, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if resp.DirectiveType != "accepted" {
			t.Fatalf("sample %d: expected accepted, got %s", i, resp.DirectiveType)
		}
		time.Sleep(150 * time.Millisecond)
	}

	// Allow background processing to complete.
	time.Sleep(200 * time.Millisecond)

	expectedTopics := []string{
		"aegis.incident.detected",
		"aegis.diagnostics.requested",
		"aegis.diagnostics.collected",
		"aegis.postmortem.requested",
	}

	events := readExpectedEvents(t, testutils.DefaultKafkaBrokers, workerID, expectedTopics)

	// Verify envelope fields are populated.
	env := events[0]
	if env.WorkerID != workerID {
		t.Errorf("expected worker_id=%s, got %s", workerID, env.WorkerID)
	}
	if env.CorrelationID != correlationID {
		t.Errorf("expected correlation_id=%s, got %s", correlationID, env.CorrelationID)
	}
	if env.IncidentID == "" {
		t.Error("incident_id should not be empty")
	}
	if env.SchemaVersion != "aegis.events.v1" {
		t.Errorf("expected schema_version=aegis.events.v1, got %s", env.SchemaVersion)
	}
}

func TestIntegration_TelemetryProcessing_GPULostCarriesGPUContext(t *testing.T) {
	testutils.WipeTestState(t, "etcd")

	stream, err := globalClients[0].StreamTelemetry(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	workerID := testutil.GetWorkerForCP(t, "cp-a", []string{"cp-a", "cp-b"})
	correlationID := "corr-" + fmt.Sprint(time.Now().UnixNano())
	if err := stream.Send(&aegisv1.AgentTelemetry{
		WorkerId:      workerID,
		NodeId:        "gpu-node-7",
		Timestamp:     time.Now().UTC().Format(time.RFC3339Nano),
		CorrelationId: correlationID,
		Gpus: []*aegisv1.GpuDeviceTelemetry{
			{Index: 0, Uuid: "GPU-aaaa", Health: aegisv1.GpuHealth_GPU_HEALTH_OK},
			{Index: 1, Uuid: "GPU-bbbb", Health: aegisv1.GpuHealth_GPU_HEALTH_LOST, Xids: []uint32{79}},
		},
		Artifacts: []*aegisv1.DiagnosticArtifact{{
			Kind:    aegisv1.ArtifactKind_ARTIFACT_KIND_XID_LOG,
			Source:  "nvml-events",
			Summary: "XID 79 x1 on GPU 1 (GPU has fallen off the bus)",
			Content: "2026-10-28T10:00:00.000000Z GPU 1 GPU-bbbb XID 79: GPU has fallen off the bus",
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if resp, err := stream.Recv(); err != nil || resp.DirectiveType != "accepted" {
		t.Fatalf("expected accepted, got %v %v", resp, err)
	}

	events := readExpectedEvents(t, testutils.DefaultKafkaBrokers, workerID, []string{
		"aegis.incident.detected",
		"aegis.diagnostics.requested",
		"aegis.diagnostics.collected",
		"aegis.postmortem.requested",
	})
	detected, requested := events[0].Payload, events[3].Payload
	if detected["failure_type"] != string(state.FailureGPULost) || detected["node_id"] != "gpu-node-7" {
		t.Fatalf("incident.detected: %#v", detected)
	}
	if gpu, _ := detected["gpu"].(map[string]any); gpu == nil || gpu["uuid"] != "GPU-bbbb" {
		t.Fatalf("incident.detected gpu: %#v", detected["gpu"])
	}
	artifacts, _ := requested["artifacts"].([]any)
	if len(artifacts) != 1 || artifacts[0].(map[string]any)["kind"] != "XID_LOG" {
		t.Fatalf("postmortem.requested artifacts: %#v", requested["artifacts"])
	}
}

func TestIntegration_GracefulShutdown_NoMissedHeartbeat(t *testing.T) {
	testutils.WipeTestState(t, "etcd")

	stream, err := globalClients[0].StreamTelemetry(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	workerID := testutil.GetWorkerForCP(t, "cp-a", []string{"cp-a", "cp-b"})
	for _, lifecycle := range []aegisv1.Lifecycle{aegisv1.Lifecycle_LIFECYCLE_UNSPECIFIED, aegisv1.Lifecycle_LIFECYCLE_SHUTTING_DOWN} {
		if err := stream.Send(&aegisv1.AgentTelemetry{
			WorkerId:           workerID,
			Timestamp:          time.Now().UTC().Format(time.RFC3339Nano),
			TemperatureCelsius: 55,
			Lifecycle:          lifecycle,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Recv(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = stream.CloseSend()

	// Default heartbeat expiry is 15s; give the expiry loop time to (not) fire.
	time.Sleep(18 * time.Second)
	assertNoEvents(t, testutils.DefaultKafkaBrokers, workerID, "", "aegis.incident.detected")
}

func TestIntegration_TelemetryProcessing_HealthyNoIncident(t *testing.T) {
	testutils.WipeTestState(t, "etcd")

	client := globalClients[0]

	stream, err := client.StreamTelemetry(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	workerID := testutil.GetWorkerForCP(t, "cp-a", []string{"cp-a", "cp-b"})

	// Send healthy telemetry — no incident should be created.
	var correlationId = "corr-" + fmt.Sprint(time.Now().UnixNano())
	for i := 0; i < 5; i++ {
		if err := stream.Send(&aegisv1.AgentTelemetry{
			WorkerId:           workerID,
			Timestamp:          time.Now().UTC().Format(time.RFC3339Nano),
			GpuUtilization:     0.4,
			TemperatureCelsius: 55,
			ModelServerHealthy: proto.Bool(true),
			VramUsedBytes:      20,
			VramTotalBytes:     100,
			CorrelationId:      correlationId,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Recv(); err != nil {
			t.Fatal(err)
		}
	}

	time.Sleep(200 * time.Millisecond)
	assertNoEvents(t, testutils.DefaultKafkaBrokers, workerID, correlationId, "aegis.incident.detected")
}

func TestIntegration_TelemetryProcessing_ModelUnhealthyImmediate(t *testing.T) {
	testutils.WipeTestState(t, "etcd")

	client := globalClients[0]

	stream, err := client.StreamTelemetry(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	workerID := testutil.GetWorkerForCP(t, "cp-a", []string{"cp-a", "cp-b"})

	// Model server unhealthy triggers immediately (no sustained count needed).
	if err := stream.Send(&aegisv1.AgentTelemetry{
		WorkerId:           workerID,
		Timestamp:          time.Now().UTC().Format(time.RFC3339Nano),
		ModelServerHealthy: proto.Bool(false),
		CorrelationId:      "corr-" + fmt.Sprint(time.Now().UnixNano()),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}

	time.Sleep(200 * time.Millisecond)

	events := readExpectedEvents(t, testutils.DefaultKafkaBrokers, workerID, []string{"aegis.incident.detected"})
	payload := events[0].Payload
	if ft, ok := payload["failure_type"]; ok {
		if ft != "model_unhealthy" {
			t.Errorf("expected failure_type=model_unhealthy, got %v", ft)
		}
	}
}

func TestIntegration_SubmitDiagnostics_Accepted(t *testing.T) {
	testutils.WipeTestState(t, "etcd")

	client := globalClients[0]

	ack, err := client.SubmitDiagnostics(context.Background(), &aegisv1.DiagnosticBundle{
		WorkerId:         "worker-1",
		IncidentId:       "inc_test123",
		DiagnosticStatus: "complete",
		JsonPayload:      `{"ok":true}`,
		CorrelationId:    "corr-" + fmt.Sprint(time.Now().UnixNano()),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !ack.Accepted {
		t.Fatalf("expected accepted=true, got %v", ack.Accepted)
	}
}

func TestIntegration_SubmitDiagnostics_InvalidArgument(t *testing.T) {
	testutils.WipeTestState(t, "etcd")

	client := globalClients[0]

	// Missing required fields.
	_, err := client.SubmitDiagnostics(context.Background(), &aegisv1.DiagnosticBundle{})
	if err == nil {
		t.Fatal("expected error for empty worker_id/incident_id")
	}
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %v", err)
	}
}

func TestIntegration_HandleDetection_CorruptFSM_DropsTelemetry(t *testing.T) {
	testutils.WipeTestState(t, "etcd")

	// 1. Manually insert a DLQ marker for a worker in Etcd.
	workerID := testutil.GetWorkerForCP(t, "cp-a", []string{"cp-a", "cp-b"})
	store, _ := membership.NewEtcdStore([]string{testutils.DefaultEtcdUrls})
	if err := store.SetDLQMarker(context.Background(), workerID, string(state.FailureSynthetic), "manual corrupt marker"); err != nil {
		t.Fatalf("failed to set DLQ marker: %v", err)
	}

	// 2. Send telemetry for that worker.
	client := globalClients[0]
	stream, err := client.StreamTelemetry(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	var correlationId = "corr-" + fmt.Sprint(time.Now().UnixNano())
	if err := stream.Send(&aegisv1.AgentTelemetry{
		WorkerId:           workerID,
		Timestamp:          time.Now().UTC().Format(time.RFC3339Nano),
		ModelServerHealthy: proto.Bool(true),
		SyntheticFailure:   string(state.FailureSynthetic),
		CorrelationId:      correlationId,
	}); err != nil {
		t.Fatal(err)
	}

	resp, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if resp.DirectiveType != "accepted" {
		t.Fatalf("expected accepted, got %s", resp.DirectiveType)
	}

	// 3. Wait briefly to allow async processing, then verify NO incident detected event was emitted.
	time.Sleep(2 * time.Second)
	assertNoEvents(t, testutils.DefaultKafkaBrokers, workerID, correlationId, "aegis.incident.detected")
}
