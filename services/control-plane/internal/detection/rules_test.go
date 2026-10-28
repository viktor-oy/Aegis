package detection

import (
	"testing"
	"time"

	"github.com/aegis/aegis/services/control-plane/internal/state"
)

func TestSustainedTemperatureDetection(t *testing.T) {
	window := NewWindow(DefaultRules())
	now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
	for i := 0; i < 2; i++ {
		if _, detected := window.Add(sample(now.Add(time.Duration(i)*time.Second), 88, true)); detected {
			t.Fatal("temperature must be sustained before detection")
		}
	}
	result, detected := window.Add(sample(now.Add(3*time.Second), 89, true))
	if !detected {
		t.Fatal("expected sustained overheat detection")
	}
	if result.FailureType != state.FailureGPUOverheat {
		t.Fatalf("unexpected failure type %s", result.FailureType)
	}
}

func TestModelServerUnhealthyIsImmediate(t *testing.T) {
	window := NewWindow(DefaultRules())
	result, detected := window.Add(sample(time.Now(), 65, false))
	if !detected || result.FailureType != state.FailureModelUnhealthy {
		t.Fatalf("expected model server unhealthy detection, got %#v detected=%v", result, detected)
	}
}

func TestIsFreshDropsStaleAndOutOfOrderTelemetry(t *testing.T) {
	window := NewWindow(DefaultRules())
	now := time.Now()

	// 1. First sample is always fresh
	s1 := sample(now, 65, true)
	if !window.IsFresh(s1) {
		t.Fatal("expected first sample to be fresh")
	}
	window.Add(s1)

	// 2. Sample from the future (in order) is fresh
	s2 := sample(now.Add(1*time.Second), 65, true)
	if !window.IsFresh(s2) {
		t.Fatal("expected newer sample to be fresh")
	}
	window.Add(s2)

	// 3. Sample from the past (out of order/stale) is NOT fresh
	s3 := sample(now.Add(500*time.Millisecond), 65, true)
	if window.IsFresh(s3) {
		t.Fatal("expected out of order sample to NOT be fresh")
	}

	// 4. Sample with exact same timestamp is NOT fresh
	s4 := sample(now.Add(1*time.Second), 65, true)
	if window.IsFresh(s4) {
		t.Fatal("expected sample with exact same timestamp to NOT be fresh")
	}
}

func TestSustainedVRAMPressureDetection(t *testing.T) {
	window := NewWindow(DefaultRules())
	now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
	for i := 0; i < 3; i++ {
		s := state.TelemetrySample{
			WorkerID:           "worker-vram",
			Timestamp:          now.Add(time.Duration(i) * time.Second),
			VRAMUsedBytes:      95,
			VRAMTotalBytes:     100, // 95% > 92% threshold
			TemperatureCelsius: 60,
			ModelServerHealthy: ptr(true),
		}
		result, detected := window.Add(s)
		if i < 2 && detected {
			t.Fatal("VRAM pressure must be sustained before detection")
		}
		if i == 2 {
			if !detected {
				t.Fatal("expected sustained VRAM pressure detection")
			}
			if result.FailureType != state.FailureVRAMPressure {
				t.Fatalf("unexpected failure type %s", result.FailureType)
			}
		}
	}
}

func TestECCBurstDetection(t *testing.T) {
	window := NewWindow(DefaultRules())
	now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)

	// First sample with baseline ECC count.
	s1 := state.TelemetrySample{
		WorkerID:           "worker-ecc",
		Timestamp:          now,
		ECCErrorCount:      10,
		TemperatureCelsius: 60,
		ModelServerHealthy: ptr(true),
	}
	if _, detected := window.Add(s1); detected {
		t.Fatal("single sample should not trigger ECC burst")
	}

	// Second sample with ECC count delta >= 8.
	s2 := s1
	s2.Timestamp = now.Add(time.Second)
	s2.ECCErrorCount = 19 // delta = 9, threshold = 8
	result, detected := window.Add(s2)
	if !detected {
		t.Fatal("expected ECC burst detection")
	}
	if result.FailureType != state.FailureECCBurst {
		t.Fatalf("unexpected failure type %s", result.FailureType)
	}
}

func TestSustainedLatencySpikeDetection(t *testing.T) {
	window := NewWindow(DefaultRules())
	now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
	for i := 0; i < 3; i++ {
		s := state.TelemetrySample{
			WorkerID:           "worker-latency",
			Timestamp:          now.Add(time.Duration(i) * time.Second),
			InferenceLatencyMS: ptr(3000.0), // > 2500ms threshold
			TemperatureCelsius: 60,
			ModelServerHealthy: ptr(true),
		}
		result, detected := window.Add(s)
		if i < 2 && detected {
			t.Fatal("latency spike must be sustained before detection")
		}
		if i == 2 {
			if !detected {
				t.Fatal("expected sustained latency spike detection")
			}
			if result.FailureType != state.FailureLatencySpike {
				t.Fatalf("unexpected failure type %s", result.FailureType)
			}
		}
	}
}

func TestSyntheticFailureFlagDetection(t *testing.T) {
	window := NewWindow(DefaultRules())
	s := state.TelemetrySample{
		WorkerID:             "worker-synth",
		Timestamp:            time.Now(),
		TemperatureCelsius:   60,
		ModelServerHealthy:   ptr(true),
		SyntheticFailureFlag: "overheating",
	}
	result, detected := window.Add(s)
	if !detected {
		t.Fatal("expected synthetic failure detection")
	}
	if result.FailureType != state.FailureSynthetic {
		t.Fatalf("unexpected failure type %s", result.FailureType)
	}
}

func TestSyntheticNormalFlagNoDetection(t *testing.T) {
	window := NewWindow(DefaultRules())
	s := state.TelemetrySample{
		WorkerID:             "worker-normal",
		Timestamp:            time.Now(),
		TemperatureCelsius:   60,
		ModelServerHealthy:   ptr(true),
		SyntheticFailureFlag: "normal",
	}
	if _, detected := window.Add(s); detected {
		t.Fatal("synthetic failure flag 'normal' should not trigger detection")
	}
}

func TestTransientConditionNoDetection(t *testing.T) {
	window := NewWindow(DefaultRules())
	now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)

	// Two high-temp samples followed by a normal one — not sustained.
	window.Add(sample(now, 90, true))
	window.Add(sample(now.Add(time.Second), 90, true))
	result, detected := window.Add(sample(now.Add(2*time.Second), 60, true)) // back to normal
	if detected {
		t.Fatalf("transient condition should not trigger detection, got %#v", result)
	}
}

func TestWindowOverflowKeepsRecentSamples(t *testing.T) {
	rules := DefaultRules()
	window := NewWindow(rules)
	now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)

	// Add many healthy samples to fill the window.
	for i := 0; i < 20; i++ {
		window.Add(sample(now.Add(time.Duration(i)*time.Second), 60, true))
	}

	// Now add sustained high temp — should still detect.
	for i := 0; i < 3; i++ {
		_, detected := window.Add(sample(now.Add(time.Duration(20+i)*time.Second), 90, true))
		if i == 2 && !detected {
			t.Fatal("detection should work after window overflow")
		}
	}
}

func TestMissedHeartbeatResult(t *testing.T) {
	rules := DefaultRules()
	deadline := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)
	result := MissedHeartbeat("worker-lost", deadline, "corr-hb", rules)
	if result.FailureType != state.FailureMissedHeartbeat {
		t.Fatalf("expected missed_heartbeat, got %s", result.FailureType)
	}
	if result.Severity != state.SeverityCritical {
		t.Fatalf("expected critical severity, got %s", result.Severity)
	}
	if result.WorkerID != "worker-lost" {
		t.Fatalf("wrong worker_id: %s", result.WorkerID)
	}
	if result.CorrelationID != "corr-hb" {
		t.Fatalf("wrong correlation_id: %s", result.CorrelationID)
	}
}

func sample(ts time.Time, temp float64, modelHealthy bool) state.TelemetrySample {
	return state.TelemetrySample{
		WorkerID:           "worker-a",
		Timestamp:          ts,
		VRAMUsedBytes:      40,
		VRAMTotalBytes:     100,
		TemperatureCelsius: temp,
		ModelServerHealthy: &modelHealthy,
	}
}

func ptr[T any](v T) *T { return &v }

func gpu(index uint32, uuid string) state.GPUSample {
	return state.GPUSample{Index: index, UUID: uuid, MemoryUsedBytes: 10, MemoryTotalBytes: 100, TemperatureCelsius: 60}
}

func gpuSample(ts time.Time, gpus ...state.GPUSample) state.TelemetrySample {
	return state.TelemetrySample{WorkerID: "ns--agent-x", NodeID: "node-1", Timestamp: ts, GPUs: gpus}
}

// An agent without a model-server probe leaves the field unset. That used to read as
// "unhealthy" because proto3 bools default to false.
func TestModelServerHealthAbsentIsNotUnhealthy(t *testing.T) {
	window := NewWindow(DefaultRules())
	s := state.TelemetrySample{WorkerID: "w", Timestamp: time.Now(), TemperatureCelsius: 60}
	if result, detected := window.Add(s); detected {
		t.Fatalf("absent model-server health must not trigger detection, got %#v", result)
	}
}

func TestLatencyAbsentIsNeverSustained(t *testing.T) {
	window := NewWindow(DefaultRules())
	now := time.Now()
	window.Add(state.TelemetrySample{WorkerID: "w", Timestamp: now, InferenceLatencyMS: ptr(3000.0)})
	window.Add(state.TelemetrySample{WorkerID: "w", Timestamp: now.Add(time.Second)})
	if _, detected := window.Add(state.TelemetrySample{WorkerID: "w", Timestamp: now.Add(2 * time.Second), InferenceLatencyMS: ptr(3000.0)}); detected {
		t.Fatal("a sample without latency breaks the sustained streak")
	}
}

func TestECCBurstAfterCounterReset(t *testing.T) {
	cases := []struct {
		name   string
		series []uint64
		want   bool
	}{
		{"monotonic burst", []uint64{2, 2, 2, 5, 9, 11}, true},
		{"monotonic below threshold", []uint64{2, 3, 4, 5, 6, 7}, false},
		// GPU reset zeroes the volatile counter. Comparing against the pre-reset baseline (100)
		// kept this blind until the 100s rolled out of the window.
		{"burst right after reset", []uint64{100, 100, 100, 100, 100, 0, 4, 9}, true},
		{"reset alone is not a burst", []uint64{100, 100, 100, 0, 0, 0}, false},
		{"burst spanning the reset", []uint64{100, 104, 0, 5}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			window := NewWindow(DefaultRules())
			now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
			var detected bool
			var result state.DetectionResult
			for i, v := range tc.series {
				g := gpu(0, "GPU-aaa")
				g.ECCUncorrected = v
				result, detected = window.Add(gpuSample(now.Add(time.Duration(i)*time.Second), g))
				if detected {
					break
				}
			}
			if detected != tc.want {
				t.Fatalf("detected=%v want %v (%#v)", detected, tc.want, result)
			}
			if detected && (result.FailureType != state.FailureECCBurst || result.GPU == nil || result.GPU.UUID != "GPU-aaa") {
				t.Fatalf("unexpected result %#v", result)
			}
		})
	}
}

// A reset on one GPU must not hide a burst on another, which is what happened when a single
// summed counter went from 100 to 12.
func TestECCResetOnOneGPUDoesNotMaskBurstOnAnother(t *testing.T) {
	window := NewWindow(DefaultRules())
	now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
	steps := [][2]uint64{{100, 0}, {0, 4}, {0, 12}}
	var result state.DetectionResult
	var detected bool
	for i, st := range steps {
		g0, g3 := gpu(0, "GPU-zero"), gpu(3, "GPU-three")
		g0.ECCUncorrected, g3.ECCUncorrected = st[0], st[1]
		result, detected = window.Add(gpuSample(now.Add(time.Duration(i)*time.Second), g0, g3))
	}
	if !detected || result.GPU == nil || result.GPU.UUID != "GPU-three" {
		t.Fatalf("expected burst on GPU-three, got detected=%v %#v", detected, result)
	}
}

func TestSustainedOverheatMustBeOnSameGPU(t *testing.T) {
	window := NewWindow(DefaultRules())
	now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
	for i := 0; i < 4; i++ {
		g0, g1 := gpu(0, "GPU-zero"), gpu(1, "GPU-one")
		// The hot GPU alternates. The worker-level max would look "sustained"; no single GPU is.
		if i%2 == 0 {
			g0.TemperatureCelsius = 92
		} else {
			g1.TemperatureCelsius = 92
		}
		if result, detected := window.Add(gpuSample(now.Add(time.Duration(i)*time.Second), g0, g1)); detected {
			t.Fatalf("alternating hot GPUs are not a sustained overheat: %#v", result)
		}
	}
}

func TestPerGPUDetectionCarriesIdentity(t *testing.T) {
	window := NewWindow(DefaultRules())
	now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
	var result state.DetectionResult
	var detected bool
	for i := 0; i < 3; i++ {
		g := gpu(2, "GPU-hot")
		g.PCIBusID = "00000000:3B:00.0"
		g.TemperatureCelsius = 90
		g.MIGDevices = []state.MIGDevice{{UUID: "MIG-a"}, {UUID: "MIG-b"}}
		result, detected = window.Add(gpuSample(now.Add(time.Duration(i)*time.Second), gpu(0, "GPU-cool"), g))
	}
	if !detected || result.FailureType != state.FailureGPUOverheat {
		t.Fatalf("expected overheat, got %#v", result)
	}
	if result.NodeID != "node-1" || result.GPU == nil || result.GPU.UUID != "GPU-hot" || result.GPU.Index != 2 ||
		result.GPU.PCIBusID != "00000000:3B:00.0" || len(result.GPU.MIGUUIDs) != 2 {
		t.Fatalf("detection lost identity: %#v gpu=%#v", result, result.GPU)
	}
}

func TestGPUMissingFromSampleBreaksStreak(t *testing.T) {
	window := NewWindow(DefaultRules())
	now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
	hot := gpu(0, "GPU-hot")
	hot.TemperatureCelsius = 95
	window.Add(gpuSample(now, hot))
	window.Add(gpuSample(now.Add(time.Second), gpu(1, "GPU-other")))
	// GPU-other vanishing is its own (gpu_lost) story; what matters here is no overheat.
	if result, _ := window.Add(gpuSample(now.Add(2*time.Second), hot)); result.FailureType == state.FailureGPUOverheat {
		t.Fatal("a sample that doesn't report the GPU must break its streak")
	}
}

func TestLegacySampleHasNoGPURef(t *testing.T) {
	window := NewWindow(DefaultRules())
	now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
	var result state.DetectionResult
	for i := 0; i < 3; i++ {
		result, _ = window.Add(sample(now.Add(time.Duration(i)*time.Second), 90, true))
	}
	if result.FailureType != state.FailureGPUOverheat || result.GPU != nil {
		t.Fatalf("legacy scalars should still detect, without a GPU ref: %#v", result)
	}
}

func sdc(uuid string, run uint64, verdict string, streaks map[string]uint32) state.SDCResult {
	return state.SDCResult{GPUUUID: uuid, Test: "diagnostic", RunID: run, Verdict: verdict, ConsecutiveFailuresByCode: streaks}
}

func TestSDCNeedsReproductionWithoutOtherEvidence(t *testing.T) {
	window := NewWindow(DefaultRules())
	now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
	s1 := gpuSample(now, gpu(0, "GPU-a"))
	s1.SDCResults = []state.SDCResult{sdc("GPU-a", 1, "FAIL", map[string]uint32{"DCGM_FR_FAULTY_MEMORY": 1})}
	if _, detected := window.Add(s1); detected {
		t.Fatal("one uncorroborated failure is not an SDC yet")
	}
	s2 := gpuSample(now.Add(time.Second), gpu(0, "GPU-a"))
	s2.SDCResults = []state.SDCResult{sdc("GPU-a", 2, "FAIL", map[string]uint32{"DCGM_FR_FAULTY_MEMORY": 2})}
	result, detected := window.Add(s2)
	if !detected || result.FailureType != state.FailureSDC || result.Severity != state.SeverityCritical {
		t.Fatalf("reproduced integrity failure should be an SDC, got %#v", result)
	}
	if result.GPU == nil || result.GPU.UUID != "GPU-a" || len(result.SDCResults) != 1 {
		t.Fatalf("SDC detection lost its GPU context: %#v", result)
	}
}

func TestSDCSingleFailureCorroboratedByEvidence(t *testing.T) {
	cases := map[string]func(*state.GPUSample){
		"uncorrected ecc": func(g *state.GPUSample) { g.ECCUncorrected = 2 },
		"remap failure":   func(g *state.GPUSample) { g.RemapFailure = true },
		"memory xid":      func(g *state.GPUSample) { g.XIDs = []uint32{94} },
	}
	for name, evidence := range cases {
		t.Run(name, func(t *testing.T) {
			window := NewWindow(DefaultRules())
			now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
			window.Add(gpuSample(now, gpu(0, "GPU-a")))
			g := gpu(0, "GPU-a")
			evidence(&g)
			s := gpuSample(now.Add(time.Second), g)
			s.SDCResults = []state.SDCResult{sdc("GPU-a", 1, "FAIL", map[string]uint32{"DCGM_FR_NAN_VALUE": 1})}
			result, detected := window.Add(s)
			if !detected || result.FailureType != state.FailureSDC {
				t.Fatalf("expected corroborated SDC, got %#v", result)
			}
		})
	}
}

func TestSDCIgnoresNonIntegrityFailuresAndRepeats(t *testing.T) {
	window := NewWindow(DefaultRules())
	now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
	s := gpuSample(now, gpu(0, "GPU-a"))
	// The test couldn't run properly: not evidence of corruption.
	s.SDCResults = []state.SDCResult{sdc("GPU-a", 1, "FAIL", map[string]uint32{"DCGM_FR_CUDA_API": 5})}
	if _, detected := window.Add(s); detected {
		t.Fatal("DCGM_FR_CUDA_API is not an SDC")
	}
	// The agent repeats its latest verdict in every sample; one run is one detection.
	s2 := gpuSample(now.Add(time.Second), gpu(0, "GPU-a"))
	s2.SDCResults = []state.SDCResult{sdc("GPU-a", 7, "FAIL", map[string]uint32{"DCGM_FR_FAULTY_MEMORY": 3})}
	if _, detected := window.Add(s2); !detected {
		t.Fatal("expected SDC")
	}
	window.Clear()
	s3 := s2
	s3.Timestamp = now.Add(2 * time.Second)
	if _, detected := window.Add(s3); detected {
		t.Fatal("the same run must not fire again after Clear")
	}
}

func TestGPULost(t *testing.T) {
	window := NewWindow(DefaultRules())
	now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
	lost := gpu(1, "GPU-b")
	lost.Health = state.GPUHealthLost
	result, detected := window.Add(gpuSample(now, gpu(0, "GPU-a"), lost))
	if !detected || result.FailureType != state.FailureGPULost || result.GPU.UUID != "GPU-b" {
		t.Fatalf("expected gpu_lost on GPU-b, got %#v", result)
	}

	vanish := NewWindow(DefaultRules())
	vanish.Add(gpuSample(now, gpu(0, "GPU-a"), gpu(1, "GPU-b")))
	result, detected = vanish.Add(gpuSample(now.Add(time.Second), gpu(0, "GPU-a")))
	if !detected || result.FailureType != state.FailureGPULost || result.GPU.UUID != "GPU-b" {
		t.Fatalf("a GPU that vanishes is lost, got %#v", result)
	}
}

func TestArtifactsAreCachedAcrossClearAndAttached(t *testing.T) {
	window := NewWindow(DefaultRules())
	now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
	window.MergeArtifacts([]state.Artifact{{Kind: "GPU_STATE_DUMP", GPUUUID: "GPU-a", Content: "v1"}})
	window.MergeArtifacts([]state.Artifact{{Kind: "GPU_STATE_DUMP", GPUUUID: "GPU-a", Content: "v2"}, {Kind: "STACKTRACE", Content: "t"}})
	window.Clear()
	lost := gpu(0, "GPU-a")
	lost.Health = state.GPUHealthLost
	result, _ := window.Add(gpuSample(now, lost))
	if len(result.Artifacts) != 2 || result.Artifacts[0].Content != "v2" || result.Artifacts[1].Kind != "STACKTRACE" {
		t.Fatalf("expected latest artifacts in stable order, got %#v", result.Artifacts)
	}
}

func TestGPUIncidentsOnlyCarryThatGPUsArtifacts(t *testing.T) {
	window := NewWindow(DefaultRules())
	now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
	window.MergeArtifacts([]state.Artifact{
		{Kind: "GPU_STATE_DUMP", GPUUUID: "GPU-a"},
		{Kind: "GPU_STATE_DUMP", GPUUUID: "GPU-b"},
		{Kind: "XID_LOG"}, // worker-level: covers every GPU
	})
	lost := gpu(1, "GPU-b")
	lost.Health = state.GPUHealthLost
	result, detected := window.Add(gpuSample(now, gpu(0, "GPU-a"), lost))
	if !detected || result.FailureType != state.FailureGPULost {
		t.Fatalf("expected gpu_lost, got %#v", result)
	}
	if len(result.Artifacts) != 2 || result.Artifacts[0].GPUUUID != "GPU-b" || result.Artifacts[1].Kind != "XID_LOG" {
		t.Fatalf("expected GPU-b's dump and the XID log only, got %#v", result.Artifacts)
	}
	if all := window.ArtifactsFor(nil); len(all) != 3 {
		t.Fatalf("no GPU (missed heartbeat): expected every artifact, got %d", len(all))
	}
}
