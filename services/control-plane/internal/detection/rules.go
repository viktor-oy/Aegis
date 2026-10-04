package detection

import (
	"fmt"
	"time"

	"github.com/aegis/aegis/services/control-plane/internal/state"
)

type Rules struct {
	TemperatureCelsius      float64
	VRAMPressureRatio       float64
	ECCBurstDelta           uint64
	LatencySpikeMS          float64
	SustainedSampleCount    int
	MissedHeartbeatSeverity state.Severity
}

func DefaultRules() Rules {
	return Rules{
		TemperatureCelsius:      85,
		VRAMPressureRatio:       0.92,
		ECCBurstDelta:           8,
		LatencySpikeMS:          2500,
		SustainedSampleCount:    3,
		MissedHeartbeatSeverity: state.SeverityCritical,
	}
}

type Window struct {
	rules   Rules
	samples []state.TelemetrySample
}

func NewWindow(rules Rules) *Window {
	if rules.SustainedSampleCount <= 0 {
		rules.SustainedSampleCount = 3
	}
	return &Window{rules: rules}
}

func (w *Window) Clear() {
	w.samples = nil
}

func (w *Window) IsFresh(sample state.TelemetrySample) bool {
	if len(w.samples) == 0 {
		return true
	}
	last := w.samples[len(w.samples)-1]
	// Using Agent's timestamp as a monotonic sequence number
	// If the new sample is older than or equal to the last seen sample, it's out of order or stale.
	return sample.Timestamp.After(last.Timestamp)
}

func (w *Window) Add(sample state.TelemetrySample) (state.DetectionResult, bool) {
	w.samples = append(w.samples, sample)
	limit := max(w.rules.SustainedSampleCount, 8)
	if len(w.samples) > limit {
		w.samples = append([]state.TelemetrySample(nil), w.samples[len(w.samples)-limit:]...)
	}
	return w.Evaluate()
}

// Evaluate runs the rules in priority order and returns the first match. Worker-level rules
// (synthetic flag, model server) come first; GPU rules are evaluated per device so that a
// "sustained" condition has to hold on the same GPU, not on whichever GPU happened to be worst.
func (w *Window) Evaluate() (state.DetectionResult, bool) {
	if len(w.samples) == 0 {
		return state.DetectionResult{}, false
	}
	latest := w.samples[len(w.samples)-1]
	if latest.SyntheticFailureFlag != "" && latest.SyntheticFailureFlag != "normal" {
		return detection(latest, nil, state.FailureSynthetic, state.SeverityCritical, "agent reported synthetic failure flag"), true
	}
	if latest.ModelServerHealthy != nil && !*latest.ModelServerHealthy {
		return detection(latest, nil, state.FailureModelUnhealthy, state.SeverityCritical, "model server health check is unhealthy"), true
	}

	devices := latest.Devices()
	for _, gpu := range devices {
		if w.sustainedOnGPU(gpu.UUID, func(g state.GPUSample) bool { return g.TemperatureCelsius >= w.rules.TemperatureCelsius }) {
			return detection(latest, gpu.Ref(), state.FailureGPUOverheat, state.SeverityCritical,
				fmt.Sprintf("temperature sustained above %.1fC%s", w.rules.TemperatureCelsius, onGPU(gpu))), true
		}
	}
	for _, gpu := range devices {
		if w.sustainedOnGPU(gpu.UUID, func(g state.GPUSample) bool { return g.MemoryRatio() >= w.rules.VRAMPressureRatio }) {
			return detection(latest, gpu.Ref(), state.FailureVRAMPressure, state.SeverityWarning,
				fmt.Sprintf("vram pressure sustained above %.0f%%%s", w.rules.VRAMPressureRatio*100, onGPU(gpu))), true
		}
	}
	for _, gpu := range devices {
		if burst := w.eccBurst(gpu.UUID); burst >= w.rules.ECCBurstDelta {
			return detection(latest, gpu.Ref(), state.FailureECCBurst, state.SeverityCritical,
				fmt.Sprintf("ecc error count burst detected (+%d uncorrected)%s", burst, onGPU(gpu))), true
		}
	}
	if w.sustained(func(s state.TelemetrySample) bool {
		return s.InferenceLatencyMS != nil && *s.InferenceLatencyMS >= w.rules.LatencySpikeMS
	}) {
		return detection(latest, nil, state.FailureLatencySpike, state.SeverityWarning, fmt.Sprintf("latency sustained above %.0fms", w.rules.LatencySpikeMS)), true
	}
	return state.DetectionResult{}, false
}

func MissedHeartbeat(workerID string, deadline time.Time, correlationID string, rules Rules) state.DetectionResult {
	return state.DetectionResult{
		WorkerID:      workerID,
		FailureType:   state.FailureMissedHeartbeat,
		Severity:      rules.MissedHeartbeatSeverity,
		Reason:        "heartbeat deadline expired",
		ObservedAt:    deadline,
		CorrelationID: correlationID,
	}
}

func (w *Window) sustained(match func(state.TelemetrySample) bool) bool {
	if len(w.samples) < w.rules.SustainedSampleCount {
		return false
	}
	start := len(w.samples) - w.rules.SustainedSampleCount
	for _, sample := range w.samples[start:] {
		if !match(sample) {
			return false
		}
	}
	return true
}

// sustainedOnGPU is sustained() scoped to one GPU. A sample that doesn't report the GPU at all
// breaks the streak; we only call something sustained if we actually saw it every time.
func (w *Window) sustainedOnGPU(uuid string, match func(state.GPUSample) bool) bool {
	return w.sustained(func(s state.TelemetrySample) bool {
		gpu, ok := findGPU(s, uuid)
		return ok && match(gpu)
	})
}

// eccBurst sums the increases of the uncorrected volatile ECC counter for one GPU across the
// window. The counter is absolute and NVML zeroes it on driver reload or GPU reset (which is the
// usual recovery after an uncorrected error), so a drop means "reset": everything counted since
// then is new and we rebase on it instead of comparing against a stale pre-reset baseline.
func (w *Window) eccBurst(uuid string) uint64 {
	var (
		burst uint64
		prev  uint64
		seen  bool
	)
	for _, s := range w.samples {
		gpu, ok := findGPU(s, uuid)
		if !ok {
			continue
		}
		cur := gpu.ECCUncorrected
		switch {
		case !seen:
		case cur >= prev:
			burst += cur - prev
		default:
			burst += cur
		}
		prev, seen = cur, true
	}
	return burst
}

func findGPU(s state.TelemetrySample, uuid string) (state.GPUSample, bool) {
	for _, g := range s.Devices() {
		if g.UUID == uuid {
			return g, true
		}
	}
	return state.GPUSample{}, false
}

func onGPU(g state.GPUSample) string {
	if g.UUID == "" {
		return ""
	}
	return fmt.Sprintf(" on GPU %d (%s)", g.Index, g.UUID)
}

func detection(sample state.TelemetrySample, gpu *state.GPURef, failure state.FailureType, severity state.Severity, reason string) state.DetectionResult {
	return state.DetectionResult{
		WorkerID:      sample.WorkerID,
		NodeID:        sample.NodeID,
		GPU:           gpu,
		FailureType:   failure,
		Severity:      severity,
		Reason:        reason,
		ObservedAt:    sample.Timestamp,
		CorrelationID: sample.CorrelationID,
	}
}
