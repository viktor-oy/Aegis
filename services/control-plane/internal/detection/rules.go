package detection

import (
	"fmt"
	"sort"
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
	// SDCConfirmations is how many consecutive failing runs of an integrity check it takes to
	// call it a silent data corruption without other evidence ("reproduce before you
	// quarantine"). One failure is enough when ECC/row-remap/XID evidence backs it up.
	SDCConfirmations uint32
	// SDCIntegrityCodes are the DCGM failure reasons that mean "the GPU computed or stored a
	// wrong value", as opposed to "the test couldn't run" or "it was slow".
	SDCIntegrityCodes map[string]bool
}

func DefaultRules() Rules {
	return Rules{
		TemperatureCelsius:      85,
		VRAMPressureRatio:       0.92,
		ECCBurstDelta:           8,
		LatencySpikeMS:          2500,
		SustainedSampleCount:    3,
		MissedHeartbeatSeverity: state.SeverityCritical,
		SDCConfirmations:        2,
		SDCIntegrityCodes: map[string]bool{
			"DCGM_FR_FAULTY_MEMORY":    true, // computed value != expected (diagnostic plugin GEMM check)
			"DCGM_FR_MEMORY_MISMATCH":  true, // memtest pattern mismatch
			"DCGM_FR_NAN_VALUE":        true, // NaN where a number should be
			"DCGM_FR_L1TAG_MISCOMPARE": true,
		},
	}
}

// XIDs that point at memory integrity; corroborating evidence for an SDC verdict.
var memoryIntegrityXIDs = map[uint32]bool{48: true, 63: true, 64: true, 94: true, 95: true}

type Window struct {
	rules   Rules
	samples []state.TelemetrySample
	// Artifacts are only sent when they change, so the latest of each kind is kept here, and it
	// outlives Clear(): a detection right after another one still gets the last GPU dump.
	artifacts map[artifactKey]state.Artifact
	// Last SDC run already turned into a detection, per GPU. The agent repeats its latest result
	// in every sample, and one failing run must not become an incident on every heartbeat.
	sdcReported map[string]uint64
}

type artifactKey struct {
	kind string
	gpu  string
}

func NewWindow(rules Rules) *Window {
	if rules.SustainedSampleCount <= 0 {
		rules.SustainedSampleCount = 3
	}
	if rules.SDCConfirmations == 0 {
		rules.SDCConfirmations = 2
	}
	return &Window{rules: rules, artifacts: map[artifactKey]state.Artifact{}, sdcReported: map[string]uint64{}}
}

func (w *Window) Clear() {
	w.samples = nil
}

// MergeArtifacts records the artifacts carried by a sample, replacing older versions.
func (w *Window) MergeArtifacts(artifacts []state.Artifact) {
	for _, a := range artifacts {
		w.artifacts[artifactKey{a.Kind, a.GPUUUID}] = a
	}
}

// Artifacts returns the cached artifacts in a stable order (kind, then GPU).
func (w *Window) Artifacts() []state.Artifact {
	out := make([]state.Artifact, 0, len(w.artifacts))
	for _, a := range w.artifacts {
		out = append(out, a)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Kind != out[j].Kind {
			return out[i].Kind < out[j].Kind
		}
		return out[i].GPUUUID < out[j].GPUUUID
	})
	return out
}

// ArtifactsFor is what an incident on `gpu` gets: that GPU's artifacts plus the worker-level ones
// (XID log, stack trace). The other GPUs' state dumps are noise in a per-GPU incident report. A nil gpu
// (missed heartbeat, legacy scalar rules) gets everything: the whole node is the subject then.
func (w *Window) ArtifactsFor(gpu *state.GPURef) []state.Artifact {
	all := w.Artifacts()
	if gpu == nil || gpu.UUID == "" {
		return all
	}
	out := all[:0]
	for _, a := range all {
		if a.GPUUUID == "" || a.GPUUUID == gpu.UUID {
			out = append(out, a)
		}
	}
	return out
}

// Latest is the most recent sample in the window, if any.
func (w *Window) Latest() (state.TelemetrySample, bool) {
	if len(w.samples) == 0 {
		return state.TelemetrySample{}, false
	}
	return w.samples[len(w.samples)-1], true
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
		return w.detection(latest, nil, state.FailureSynthetic, state.SeverityCritical, "agent reported synthetic failure flag"), true
	}
	if gpu, reason, lost := w.lostGPU(latest); lost {
		return w.detection(latest, gpu.Ref(), state.FailureGPULost, state.SeverityCritical, reason), true
	}
	if result, ok := w.silentDataCorruption(latest); ok {
		return result, true
	}
	if latest.ModelServerHealthy != nil && !*latest.ModelServerHealthy {
		return w.detection(latest, nil, state.FailureModelUnhealthy, state.SeverityCritical, "model server health check is unhealthy"), true
	}

	devices := latest.Devices()
	for _, gpu := range devices {
		if w.sustainedOnGPU(gpu.UUID, func(g state.GPUSample) bool { return g.TemperatureCelsius >= w.rules.TemperatureCelsius }) {
			return w.detection(latest, gpu.Ref(), state.FailureGPUOverheat, state.SeverityCritical,
				fmt.Sprintf("temperature sustained above %.1fC%s", w.rules.TemperatureCelsius, onGPU(gpu))), true
		}
	}
	for _, gpu := range devices {
		if w.sustainedOnGPU(gpu.UUID, func(g state.GPUSample) bool { return g.MemoryRatio() >= w.rules.VRAMPressureRatio }) {
			return w.detection(latest, gpu.Ref(), state.FailureVRAMPressure, state.SeverityWarning,
				fmt.Sprintf("vram pressure sustained above %.0f%%%s", w.rules.VRAMPressureRatio*100, onGPU(gpu))), true
		}
	}
	for _, gpu := range devices {
		if burst := w.eccBurst(gpu.UUID); burst >= w.rules.ECCBurstDelta {
			return w.detection(latest, gpu.Ref(), state.FailureECCBurst, state.SeverityCritical,
				fmt.Sprintf("ecc error count burst detected (+%d uncorrected)%s", burst, onGPU(gpu))), true
		}
	}
	if w.sustained(func(s state.TelemetrySample) bool {
		return s.InferenceLatencyMS != nil && *s.InferenceLatencyMS >= w.rules.LatencySpikeMS
	}) {
		return w.detection(latest, nil, state.FailureLatencySpike, state.SeverityWarning, fmt.Sprintf("latency sustained above %.0fms", w.rules.LatencySpikeMS)), true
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

// lostGPU reports a GPU the agent says is LOST, or one that was in the previous sample and has
// vanished from this one (some drivers stop enumerating a GPU that fell off the bus).
func (w *Window) lostGPU(latest state.TelemetrySample) (state.GPUSample, string, bool) {
	for _, g := range latest.GPUs {
		if g.Health == state.GPUHealthLost {
			return g, fmt.Sprintf("GPU %d (%s) is lost: fell off the bus or became inaccessible", g.Index, g.UUID), true
		}
	}
	if len(w.samples) < 2 || len(latest.GPUs) == 0 {
		return state.GPUSample{}, "", false
	}
	prev := w.samples[len(w.samples)-2]
	for _, g := range prev.GPUs {
		if _, ok := findGPU(latest, g.UUID); !ok {
			return g, fmt.Sprintf("GPU %d (%s) disappeared from the agent's device list", g.Index, g.UUID), true
		}
	}
	return state.GPUSample{}, "", false
}

// silentDataCorruption turns SDC verdicts into a detection. A failed integrity check that
// reproduced (SDCConfirmations runs in a row) is enough on its own; a single failure needs
// corroboration on the same GPU: uncorrected ECC growth, a row-remap failure, or a memory XID.
func (w *Window) silentDataCorruption(latest state.TelemetrySample) (state.DetectionResult, bool) {
	for _, r := range latest.SDCResults {
		if r.Verdict != "FAIL" || w.sdcReported[r.GPUUUID] == r.RunID {
			continue
		}
		var code string
		var streak uint32
		for c, n := range r.ConsecutiveFailuresByCode {
			if w.rules.SDCIntegrityCodes[c] && n > streak {
				code, streak = c, n
			}
		}
		if code == "" {
			continue
		}
		reason := ""
		switch {
		case streak >= w.rules.SDCConfirmations:
			reason = fmt.Sprintf("%s failed %s in %d consecutive runs", r.Test, code, streak)
		default:
			if evidence := w.integrityEvidence(r.GPUUUID); evidence != "" {
				reason = fmt.Sprintf("%s failed %s, corroborated by %s", r.Test, code, evidence)
			}
		}
		if reason == "" {
			continue
		}
		w.sdcReported[r.GPUUUID] = r.RunID
		var ref *state.GPURef
		if g, ok := findGPU(latest, r.GPUUUID); ok {
			ref = g.Ref()
		} else {
			ref = &state.GPURef{UUID: r.GPUUUID}
		}
		return w.detection(latest, ref, state.FailureSDC, state.SeverityCritical,
			fmt.Sprintf("silent data corruption suspected on %s: %s", r.GPUUUID, reason)), true
	}
	return state.DetectionResult{}, false
}

func (w *Window) integrityEvidence(uuid string) string {
	if burst := w.eccBurst(uuid); burst > 0 {
		return fmt.Sprintf("+%d uncorrected ECC errors", burst)
	}
	for i := len(w.samples) - 1; i >= 0; i-- {
		g, ok := findGPU(w.samples[i], uuid)
		if !ok {
			continue
		}
		if g.RemapFailure {
			return "a row-remapping failure"
		}
		for _, x := range g.XIDs {
			if memoryIntegrityXIDs[x] {
				return fmt.Sprintf("XID %d", x)
			}
		}
	}
	return ""
}

func (w *Window) detection(sample state.TelemetrySample, gpu *state.GPURef, failure state.FailureType, severity state.Severity, reason string) state.DetectionResult {
	return state.DetectionResult{
		WorkerID:      sample.WorkerID,
		NodeID:        sample.NodeID,
		GPU:           gpu,
		FailureType:   failure,
		Severity:      severity,
		Reason:        reason,
		ObservedAt:    sample.Timestamp,
		CorrelationID: sample.CorrelationID,
		GPUs:          sample.GPUs,
		SDCResults:    sample.SDCResults,
		Artifacts:     w.ArtifactsFor(gpu),
	}
}
