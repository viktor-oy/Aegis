package state

import (
	"crypto/rand"
	"encoding/hex"
	"time"
)

type WorkerHealthState string

const (
	WorkerHealthy              WorkerHealthState = "HEALTHY"
	WorkerSuspected            WorkerHealthState = "SUSPECTED"
	WorkerDiagnosticsTriggered WorkerHealthState = "DIAGNOSTICS_TRIGGERED"
	WorkerDiagnosticsCollected WorkerHealthState = "DIAGNOSTICS_COLLECTED"
	WorkerPostmortemRequested  WorkerHealthState = "POSTMORTEM_REQUESTED"
	WorkerPostmortemGenerated  WorkerHealthState = "POSTMORTEM_GENERATED"
	WorkerDeliveryInProgress   WorkerHealthState = "DELIVERY_IN_PROGRESS"
	WorkerDelivered            WorkerHealthState = "DELIVERED"
	WorkerDeliveryFailed       WorkerHealthState = "DELIVERY_FAILED"
	WorkerResolved             WorkerHealthState = "RESOLVED"
)

type FailureType string

func CreateProducerRef(id string) string {
	return "aegis-control-plane/" + id
}

const (
	FailureMissedHeartbeat FailureType = "missed_heartbeat"
	FailureGPUOverheat     FailureType = "gpu_overheat"
	FailureVRAMPressure    FailureType = "vram_pressure"
	FailureECCBurst        FailureType = "ecc_burst"
	FailureModelUnhealthy  FailureType = "model_unhealthy"
	FailureLatencySpike    FailureType = "latency_spike"
	FailureSynthetic       FailureType = "synthetic_failure"
	FailureGPULost         FailureType = "gpu_lost"
	FailureSDC             FailureType = "silent_data_corruption"
)

type Severity string

const (
	SeverityWarning  Severity = "warning"
	SeverityCritical Severity = "critical"
)

type TelemetrySample struct {
	WorkerID   string
	NodeID     string
	Timestamp  time.Time
	ReceivedAt time.Time

	// Worker-level scalars. For per-GPU agents these hold the worst case across GPUs; rules read
	// GPUs when present and fall back to these for older agents (see Devices).
	GPUUtilization     float64
	VRAMUsedBytes      uint64
	VRAMTotalBytes     uint64
	TemperatureCelsius float64
	PowerWatts         float64
	ECCErrorCount      uint64

	// Model-server signals are nil when the agent has no model-server probe. A nil value must
	// never be read as "unhealthy" or "0 ms".
	InferenceLatencyMS *float64
	LocalQueueDepth    *uint64
	ModelServerHealthy *bool

	SyntheticFailureFlag string
	CorrelationID        string
	// ShuttingDown is the agent's last sample before a graceful exit (pod deletion, rollout).
	ShuttingDown bool
	GPUs         []GPUSample
	SDCResults   []SDCResult
	Artifacts    []Artifact
}

// SDCResult is the latest silent-data-corruption test verdict for one GPU, as the agent saw it.
// The agent only reports; the silent_data_corruption rule decides.
type SDCResult struct {
	GPUUUID                   string            `json:"gpu_uuid"`
	Test                      string            `json:"test"`
	RunID                     uint64            `json:"run_id"`
	StartedAt                 string            `json:"started_at,omitempty"`
	FinishedAt                string            `json:"finished_at,omitempty"`
	Verdict                   string            `json:"verdict"`
	ErrorCodes                []string          `json:"error_codes,omitempty"`
	ConsecutiveFailuresByCode map[string]uint32 `json:"consecutive_failures_by_code,omitempty"`
	Message                   string            `json:"message,omitempty"`
	Source                    string            `json:"source,omitempty"`
}

// Artifact is a sanitized GPU state dump, XID log, SDC report or stack trace from the agent.
// Content is already scrubbed on the node; the composer scrubs again before the LLM call.
type Artifact struct {
	Kind              string            `json:"kind"`
	GPUUUID           string            `json:"gpu_uuid,omitempty"`
	Source            string            `json:"source,omitempty"`
	Summary           string            `json:"summary,omitempty"`
	Content           string            `json:"content,omitempty"`
	ContentSHA256     string            `json:"content_sha256,omitempty"`
	OriginalSizeBytes uint64            `json:"original_size_bytes,omitempty"`
	Truncated         bool              `json:"truncated,omitempty"`
	RedactionCounts   map[string]uint32 `json:"redaction_counts,omitempty"`
}

type GPUHealth string

const (
	GPUHealthUnknown  GPUHealth = ""
	GPUHealthOK       GPUHealth = "OK"
	GPUHealthDegraded GPUHealth = "DEGRADED"
	GPUHealthLost     GPUHealth = "LOST"
)

type MIGDevice struct {
	Index             uint32 `json:"index"`
	UUID              string `json:"uuid"`
	GPUInstanceID     uint32 `json:"gpu_instance_id"`
	ComputeInstanceID uint32 `json:"compute_instance_id"`
	Profile           string `json:"profile,omitempty"`
}

// GPUSample is one physical GPU as reported by the agent.
type GPUSample struct {
	Index              uint32      `json:"index"`
	UUID               string      `json:"uuid"`
	PCIBusID           string      `json:"pci_bus_id,omitempty"`
	Name               string      `json:"name,omitempty"`
	Health             GPUHealth   `json:"health,omitempty"`
	MIGDevices         []MIGDevice `json:"mig_devices,omitempty"`
	Utilization        float64     `json:"utilization"`
	MemoryUsedBytes    uint64      `json:"memory_used_bytes"`
	MemoryTotalBytes   uint64      `json:"memory_total_bytes"`
	TemperatureCelsius float64     `json:"temperature_celsius"`
	PowerWatts         float64     `json:"power_watts"`
	ThrottleReasons    uint64      `json:"throttle_reasons,omitempty"`
	ECCCorrected       uint64      `json:"ecc_corrected_volatile"`
	ECCUncorrected     uint64      `json:"ecc_uncorrected_volatile"`
	RemapPending       bool        `json:"remap_pending,omitempty"`
	RemapFailure       bool        `json:"remap_failure,omitempty"`
	XIDs               []uint32    `json:"xids,omitempty"`
}

func (g GPUSample) MemoryRatio() float64 {
	if g.MemoryTotalBytes == 0 {
		return 0
	}
	return float64(g.MemoryUsedBytes) / float64(g.MemoryTotalBytes)
}

// Ref returns the identity of this GPU, or nil for the legacy pseudo-device of an agent that
// only reports worker-level scalars.
func (g GPUSample) Ref() *GPURef {
	if g.UUID == "" {
		return nil
	}
	ref := &GPURef{Index: g.Index, UUID: g.UUID, PCIBusID: g.PCIBusID}
	if len(g.MIGDevices) > 0 {
		ref.MIGUUIDs = make([]string, 0, len(g.MIGDevices))
		for _, m := range g.MIGDevices {
			ref.MIGUUIDs = append(ref.MIGUUIDs, m.UUID)
		}
	}
	return ref
}

// Devices returns the GPUs a rule should look at. Agents that predate per-GPU telemetry are
// treated as a single anonymous GPU built from the worker-level scalars.
func (s TelemetrySample) Devices() []GPUSample {
	if len(s.GPUs) > 0 {
		return s.GPUs
	}
	return []GPUSample{{
		Utilization:        s.GPUUtilization,
		MemoryUsedBytes:    s.VRAMUsedBytes,
		MemoryTotalBytes:   s.VRAMTotalBytes,
		TemperatureCelsius: s.TemperatureCelsius,
		PowerWatts:         s.PowerWatts,
		ECCUncorrected:     s.ECCErrorCount,
	}}
}

func (s TelemetrySample) VRAMRatio() float64 {
	if s.VRAMTotalBytes == 0 {
		return 0
	}
	return float64(s.VRAMUsedBytes) / float64(s.VRAMTotalBytes)
}

// GPURef identifies the GPU an incident is about. MIGUUIDs lists the MIG instances carved out of
// it so a downstream controller can map the incident to the pods that were using them.
type GPURef struct {
	Index    uint32   `json:"index"`
	UUID     string   `json:"uuid"`
	PCIBusID string   `json:"pci_bus_id,omitempty"`
	MIGUUIDs []string `json:"mig_uuids,omitempty"`
}

type DetectionResult struct {
	WorkerID      string
	NodeID        string
	GPU           *GPURef
	FailureType   FailureType
	Severity      Severity
	Reason        string
	ObservedAt    time.Time
	CorrelationID string
	// GPU context for the postmortem: the worker's GPUs and SDC verdicts at detection time, and
	// the latest artifact of each kind the agent sent (cached per worker, see detection.Window).
	GPUs       []GPUSample
	SDCResults []SDCResult
	Artifacts  []Artifact
}

type Incident struct {
	IncidentID    string
	WorkerID      string
	FailureType   FailureType
	State         WorkerHealthState
	Severity      Severity
	DetectedAt    time.Time
	CorrelationID string
}

type DiagnosticRequest struct {
	WorkerID      string
	IncidentID    string
	FailureType   FailureType
	RequestedAt   time.Time
	CorrelationID string
}

type DiagnosticBundle struct {
	WorkerID         string
	IncidentID       string
	CollectedAt      time.Time
	DiagnosticStatus string
	Payload          map[string]any
	CorrelationID    string
}

type EventEnvelope struct {
	EventID       string         `json:"event_id"`
	EventType     string         `json:"event_type"`
	IncidentID    string         `json:"incident_id"`
	WorkerID      string         `json:"worker_id"`
	Producer      string         `json:"producer"`
	Timestamp     time.Time      `json:"timestamp"`
	SchemaVersion string         `json:"schema_version"`
	CorrelationID string         `json:"correlation_id"`
	CausationID   string         `json:"causation_id"`
	Payload       map[string]any `json:"payload"`
}

func NewEventID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return hex.EncodeToString([]byte(time.Now().UTC().Format(time.RFC3339Nano)))
	}
	return hex.EncodeToString(b[:])
}
