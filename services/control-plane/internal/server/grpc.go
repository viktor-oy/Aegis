package server

import (
	"context"
	"io"
	"maps"
	"strings"
	"time"

	aegisv1 "github.com/aegis/aegis/gen/go/aegis/v1"
	"github.com/aegis/aegis/services/control-plane/internal/state"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// GRPCServer adapts the ControlPlane core into the proto-generated
// ControlPlaneTelemetryServer interface.
type GRPCServer struct {
	aegisv1.UnimplementedControlPlaneTelemetryServer
	cp *ControlPlane
}

// NewGRPCServer returns a gRPC server backed by the given ControlPlane.
func NewGRPCServer(cp *ControlPlane) *GRPCServer {
	return &GRPCServer{cp: cp}
}

// StreamTelemetry implements the bidirectional streaming RPC. The agent
// sends AgentTelemetry messages and receives ControlPlaneDirective responses.
func (s *GRPCServer) StreamTelemetry(stream grpc.BidiStreamingServer[aegisv1.AgentTelemetry, aegisv1.ControlPlaneDirective]) error {
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}

		sample := telemetryFromProto(msg)

		directive, err := s.cp.Ingest(stream.Context(), sample)
		if err != nil {
			if err == ErrResourceExhausted {
				return status.Error(codes.ResourceExhausted, err.Error())
			}
			return status.Errorf(codes.Internal, "ingest error: %v", err)
		}

		if err := stream.Send(directiveToProto(directive)); err != nil {
			return err
		}
	}
}

// SubmitDiagnostics accepts a diagnostic bundle pushed proactively by an agent.
func (s *GRPCServer) SubmitDiagnostics(_ context.Context, bundle *aegisv1.DiagnosticBundle) (*aegisv1.Ack, error) {
	if bundle.GetWorkerId() == "" || bundle.GetIncidentId() == "" {
		return nil, status.Error(codes.InvalidArgument, "worker_id and incident_id are required")
	}
	return &aegisv1.Ack{Accepted: true, Message: "diagnostics received"}, nil
}

// telemetryFromProto converts a proto AgentTelemetry message to the internal
// TelemetrySample type.
func telemetryFromProto(msg *aegisv1.AgentTelemetry) state.TelemetrySample {
	ts, err := time.Parse(time.RFC3339Nano, msg.GetTimestamp())
	if err != nil {
		ts = time.Now().UTC()
	}
	monotonicReceivedAt := time.Now()
	sample := state.TelemetrySample{
		WorkerID:             msg.GetWorkerId(),
		NodeID:               msg.GetNodeId(),
		Timestamp:            ts,
		ReceivedAt:           monotonicReceivedAt,
		GPUUtilization:       msg.GetGpuUtilization(),
		VRAMUsedBytes:        msg.GetVramUsedBytes(),
		VRAMTotalBytes:       msg.GetVramTotalBytes(),
		TemperatureCelsius:   msg.GetTemperatureCelsius(),
		PowerWatts:           msg.GetPowerWatts(),
		ECCErrorCount:        msg.GetEccErrorCount(),
		SyntheticFailureFlag: msg.GetSyntheticFailure(),
		CorrelationID:        msg.GetCorrelationId(),
	}
	// Copy the optional values instead of aliasing pointers into the proto message.
	if msg.InferenceLatencyMs != nil {
		v := msg.GetInferenceLatencyMs()
		sample.InferenceLatencyMS = &v
	}
	if msg.LocalQueueDepth != nil {
		v := msg.GetLocalQueueDepth()
		sample.LocalQueueDepth = &v
	}
	if msg.ModelServerHealthy != nil {
		v := msg.GetModelServerHealthy()
		sample.ModelServerHealthy = &v
	}
	if gpus := msg.GetGpus(); len(gpus) > 0 {
		sample.GPUs = make([]state.GPUSample, 0, len(gpus))
		for _, g := range gpus {
			sample.GPUs = append(sample.GPUs, gpuFromProto(g))
		}
	}
	sample.ShuttingDown = msg.GetLifecycle() == aegisv1.Lifecycle_LIFECYCLE_SHUTTING_DOWN
	for _, r := range msg.GetSdcResults() {
		sample.SDCResults = append(sample.SDCResults, state.SDCResult{
			GPUUUID:                   r.GetGpuUuid(),
			Test:                      r.GetTest(),
			RunID:                     r.GetRunId(),
			StartedAt:                 r.GetStartedAt(),
			FinishedAt:                r.GetFinishedAt(),
			Verdict:                   strings.TrimPrefix(r.GetVerdict().String(), "SDC_VERDICT_"),
			ErrorCodes:                append([]string(nil), r.GetErrorCodes()...),
			ConsecutiveFailuresByCode: maps.Clone(r.GetConsecutiveFailuresByCode()),
			Message:                   r.GetMessage(),
			Source:                    r.GetSource(),
		})
	}
	for _, a := range msg.GetArtifacts() {
		sample.Artifacts = append(sample.Artifacts, state.Artifact{
			Kind:              strings.TrimPrefix(a.GetKind().String(), "ARTIFACT_KIND_"),
			GPUUUID:           a.GetGpuUuid(),
			Source:            a.GetSource(),
			Summary:           a.GetSummary(),
			Content:           a.GetContent(),
			ContentSHA256:     a.GetContentSha256(),
			OriginalSizeBytes: a.GetOriginalSizeBytes(),
			Truncated:         a.GetTruncated(),
			RedactionCounts:   maps.Clone(a.GetRedactionCounts()),
		})
	}
	return sample
}

func gpuFromProto(g *aegisv1.GpuDeviceTelemetry) state.GPUSample {
	out := state.GPUSample{
		Index:              g.GetIndex(),
		UUID:               g.GetUuid(),
		PCIBusID:           g.GetPciBusId(),
		Name:               g.GetName(),
		Health:             gpuHealthFromProto(g.GetHealth()),
		Utilization:        g.GetUtilization(),
		MemoryUsedBytes:    g.GetMemoryUsedBytes(),
		MemoryTotalBytes:   g.GetMemoryTotalBytes(),
		TemperatureCelsius: g.GetTemperatureCelsius(),
		PowerWatts:         g.GetPowerWatts(),
		ThrottleReasons:    g.GetThrottleReasons(),
		ECCCorrected:       g.GetEccCorrectedVolatile(),
		ECCUncorrected:     g.GetEccUncorrectedVolatile(),
		RemapPending:       g.GetRemapPending(),
		RemapFailure:       g.GetRemapFailure(),
		XIDs:               append([]uint32(nil), g.GetXids()...),
	}
	for _, m := range g.GetMigDevices() {
		out.MIGDevices = append(out.MIGDevices, state.MIGDevice{
			Index:             m.GetIndex(),
			UUID:              m.GetUuid(),
			GPUInstanceID:     m.GetGpuInstanceId(),
			ComputeInstanceID: m.GetComputeInstanceId(),
			Profile:           m.GetProfile(),
		})
	}
	return out
}

func gpuHealthFromProto(h aegisv1.GpuHealth) state.GPUHealth {
	switch h {
	case aegisv1.GpuHealth_GPU_HEALTH_OK:
		return state.GPUHealthOK
	case aegisv1.GpuHealth_GPU_HEALTH_DEGRADED:
		return state.GPUHealthDegraded
	case aegisv1.GpuHealth_GPU_HEALTH_LOST:
		return state.GPUHealthLost
	default:
		return state.GPUHealthUnknown
	}
}

// directiveToProto converts an internal Directive to a proto ControlPlaneDirective.
func directiveToProto(d Directive) *aegisv1.ControlPlaneDirective {
	return &aegisv1.ControlPlaneDirective{
		DirectiveType: d.Type,
		OwnerHint:     d.OwnerHint,
		Message:       d.Message,
		CorrelationId: d.CorrelationID,
	}
}
