DOCS
=====

*****- Readme: common issues and troubleshooting guide. Also arrange rough-board
*****http endpoints in readme
- troubleshooting cap


WATCHDOG AND INCIDENT FSM
=====

****** - fix stuck-alert duplication in watchdog for a single instance (Watchdog re-publishes the same stuck incident to aegis.cp.fsm.alerts (TopicFSMAlerts) on every scan because it never modifies/deletes the Etcd state; DELIVERED/DELIVERY_FAILED count as stuck too, see the next item). Solution: advance the FSM state to a terminal STUCK_FAILED(the FSM etcd state does not use TTL, this state gives it a timeout semantics) state, or write an "alerted" marker to Etcd to skip subsequent loops.
  > [!IMPORTANT]
  > **Impl Plan Summary for STUCK_FAILED & DLQ Replay:**
  > 1. Introduce `state.WorkerStuckFailed` ("STUCK_FAILED") constant.
  > 2. Update `manager.go` `ValidTransition` to allow any active intermediate state to transition to `STUCK_FAILED`, and allow `STUCK_FAILED` -> `RESOLVED`.
  > 3. Update `ValidTransition` to explicitly allow `WorkerDeliveryFailed` -> `WorkerDelivered` to support SRE DLQ event replays without corrupting the FSM.
  > 4. In `watchdog.go` `InspectOnce`, when an incident exceeds the threshold, actively transition the FSM state in Etcd to `STUCK_FAILED`.
- watchdog counts DELIVERED/DELIVERY_FAILED as stuck: it only skips RESOLVED and HEALTHY (incident/watchdog.go:89), so every finished incident past the threshold gets an fsm_stuck_incident alert on every scan until someone resolves it. STUCK_FAILED plus a `state != STUCK_FAILED` skip stops the repeats, but a delivered incident still gets one false "stuck" alert and its DELIVERED state is overwritten. Skip these two states in that same condition, or alert once as "waiting for resolve" (new detections for that worker + error type are dropped until it's resolved, incident/manager.go:87)
- should watchdog keep publishing kafka msg?
****** - Feature: Resolved/Healthy fsm marker GC. Maybe watchdog scan can handle(with acquireFSMLock) this. Note that FSM corrupt marker does not need to GC because it will be deleted by aegiscli, just ensure --force(without --fix-corrupt-fsm) will fail if there is FSM corrupt marker
- sometimes log shows no corruption exists and stuck heartbeat keeps showing despite services/infra being up for the FSM to progress
- investigate missing `current_state` and `incident_id` fields in watchdog stuck incident log output. IMPORTANT FOR scenario runner log observability UX

- FSM consumer drops an event when the FSM lock is busy: it returns nil (incident/fsm_consumer.go:116-119 for report.generated, :227-232 for delivery status, the TODO at :228), so the loop in control-plane/main.go:356-367 commits the offset and the event is gone. report.generated and delivery.status are separate consumers racing for the same 5s lock, so a fast sink can hit this in a normal run, and the FSM sits in DELIVERY_IN_PROGRESS until someone resolves it. Fix: return a lock-busy error so the 5s retry kicks in without a commit. Cost: if a CP dies holding the manager's 10m lock lease, that topic waits up to 10m
- malformed JSON on an FSM topic is retried every 5s forever, stalls the partition
- report.generated retried after partial progress corrupts the FSM (fsm_consumer.go:136-163): if REPORT_GENERATED is written but DELIVERY_IN_PROGRESS or the deferred replay then fails, the handler returns an error and the message is retried. The retry finds DELIVERY_IN_PROGRESS (or DELIVERED), so REPORT_GENERATED is illegal and the FSM gets marked corrupt. Fix: treat it as already applied when the stored fence equals this offset, or do the whole step in one Etcd txn
- missed-heartbeat incident lost on a failed detection: ExpireHeartbeats now carries on past a failed worker, but Expired() already popped it and nothing re-arms its deadline, so if HandleDetection fails (Etcd down, Kafka publish error) that worker never gets an incident. Fix: re-push it with a short retry deadline
- CP: fix the delivery-status envelope fallback in `handleDeliveryStatus` (fsm_consumer.go). Any JSON object decodes into the flat result struct, so the envelope branch only runs on a decode error; an envelope-shaped status is read with an empty `status` and dropped as "non-terminal". Nothing sends envelopes there today (sink, scenario runner and tests send the bare result). Either delete the fallback or detect envelopes properly (e.g. by `payload`) if the sink moves to the common envelope.
- HandleDetection: re-read the FSM state after AcquireFSMLock (double-checked locking). The pre-lock read is a TOCTOU; mostly harmless because the lock is a try-lock, but a goroutine stalled between its read and the lock for a whole incident flow writes a false corrupt-FSM marker.
- ensure the right TTL is set on the distributed lock
- analyze the effect of timeouts on all distributed lock usage. It maybe a watchdog is needed, also ensure the system is still protected if watchdog malfunctions(e.g. too late teimout refresh or failure)

- only an early DELIVERED is deferred. An early DELIVERY_FAILED (aegis.report.delivery.dlq) while REPORT_REQUESTED corrupts the FSM. Same for a `status: "dlq"` on the status topic: both count as DLQ (incident/fsm_consumer.go:253) and only `delivered` gets the deferral branch (:257-284). It's the same composer/sink race as the DELIVERED one, it just needs every sink to fail. Fix: defer it too, under its own key, and replay whichever one is parked
- a DELIVERED that can't be parked is lost: a DeferEvent error is only logged (DEFER_ERR, fsm_consumer.go:278-279) and the handler returns nil, so the offset is committed. Return the error so the 5s retry kicks in
- deferral expiry: AEGIS_FSM_DEFERRAL_TOLERANCE_SECONDS (120) < watchdog interval (300), so a deferral can expire between two scans and never get flagged. The chart never sets AEGIS_FSM_WATCHDOG_INTERVAL_SECONDS, so the code default 300 applies (watchdog.go:34); tolerance is read at watchdog.go:178-183. Once the lease lapses the parked DELIVERED is gone: a late report.generated then leaves the FSM in DELIVERY_IN_PROGRESS, which only raises stuck alerts, never a marker. Fix: tolerance >= interval, checked at startup
- alternative(especially because redisTTL still introduces determinism even if the value is large and lag forgiving) to redis approach of enforcing FSM chronological determinism: consolidate Kafka topics into a generalized firehose event topic to strictly enforce FSM chronological determinism via single-partition routing.
- NOTE: The Redis approach is vulnerable to Polling Blindness (a Nyquist theorem violation) where the Watchdog can sleep through the expiration of a deferred event. The firehose architecture prevents this entirely.

- replace dlq with fsm: "aegis:cp:dlq:corrupt:*"
- it seems corrID is not saved in DLQ corrupt marker. 
- CORRUPT_FSM log: print all important details
- obsv to track corrupt FSM count and SRE CLI to inform the dev of possible causes and how it should not be taken seriously
- confirm retry, dlq mechanics

- ensure validtransition() and other validate methods work correctly and are used
- implement errorType preemption (partition Kafka by worker_id; make Preemption Matrix an explicit constant; if CP starts getting heartbeats again only heartbeat error can be preempted; fatal errors preempt warning states)
- FSM versioning. Also acts as a more rigid approach to detecting stale events.
- fsm(including matrix) versioning for backward compactibility with active FSM after aegis is upgraded
- Make the strict FSM feature optional
- make FSM optional and switch to a distributed CP store entirely
- FSM chain of events/trail and report to aegis devs


SRE CLI
=====

- format ageiscli output properly
- why is cli --force not asking y/n. Ensure tested
- let aegiscli take a --fix-all param, which should present a text prompt for better Disaster Mgmt instead of y/n . Ensure tested
- is the SRE-CLI tool its args and arg combination complex(is readme examples)? Even the conditions look complex
- ensure `--fix-corrupt-fsm` in SRE CLI checks for evidence of corruption (e.g., DLQ marker presence) before allowing the reset.
- NOTE: SRE-CLI fixing an FSM that has unprocessed kafka msg will cause that msg to become orphaned stray msg. A similar event(from agent) can trigger an identical kafka msg(workerID+errType), hence two msgs exists increasing the likelihood of FSM corruption. This should be tackled(maybe FSM idempotence)
- aegis-cli writes etcd without the FSM lock, can race the FSM consumer
- SRE replay of aegis.report.generated to regenerate/redeliver a report: sinks answer duplicate_skipped and the CP marks a DELIVERED FSM corrupt


SECURITY
=====

******- validate IDs on the CP side too: etcd keys use ":" as a separator, so ":" in IDs can cause key splitting bugs and injection vulns. The C++ agent already rejects worker/node IDs outside [a-z0-9.-] (exits 78), but CP ingest takes worker_id/node_id as-is (telemetryFromProto in grpc.go), so any other client can still send ":"
????? - [ ] Wire production gRPC mTLS once certificate issuance is decided.
- [ ] Security hardening the README used to claim, none of it built yet:
  - Kafka authentication and ACLs
  - Etcd authentication (the chart has `auth.rbac.create: false`)
  - NetworkPolicies
  - least-privilege ServiceAccounts
  - rate limiting (CP ingest only sheds load with `ResourceExhausted`)
  - secret rotation notes
  - pod-level `podSecurityContext` on the Aegis workloads (only container-level is set)
- AEGIS_REDACTION_KEY: chart only wires the Secret when agent.redactionKeySecret.name is set, nothing sets it, so every pod gets a random key


AGENT AND GPU DATA
=====

*****- synthetic source realism: profiles (h100/a100/l4 memory sizes), temperatures and the thermal-slowdown bit are realistic, but it's still one GPU with fixed utilization/power and no MIG or XIDs. GPU-MOCK (nvml-mock H100 profile) is the realistic path now; decide whether SYNTHETIC needs more
- strip out agent "backoff" check
- opt-in AEGIS_CRASH_DUMP_DIR for real stack traces: a read-only hostPath a cooperating runtime writes to (Python faulthandler, NCCL flight recorder, CUDA coredump summaries), polled by the collector. Conflicts with the "AI runtimes are black boxes" rule, so opt-in only; weigh against the k8s controller passing the crashed container's termination message / previous logs.
- agent boot id + sequence number in AgentTelemetry: timestamps are strictly increasing per process now, but a crash-restart reusing the same AEGIS_WORKER_ID override after an NTP step can still look stale to the CP until the clock catches up (pod-instance ids don't hit this).
- agent: model-server probe for GPU/GPU-MOCK (health, latency, queue depth). The fields are optional so the CP rules skip them today.
- agent: redirect-loop guard (two CPs with briefly different rings can bounce an agent back and forth with no backoff).
- agent: AMD provider (amdsmi) behind the same GpuProvider interface; AEGIS_GPU_VENDOR=amd exits 78 for now.
- add GPU brand/model agnostic interface in the code and test implemented brands/model on real GPUs. Start with free and cheap GPU you can access.
????? - if real GPU collector has not yet been tested, then stash it


DIAGNOSTICS (TriggerDiagnostics)
=====

- implement TriggerDiagnostics in agent and let CP actually call it
  > assessment: when this lands, move HandleDetection off the ingest workers (bounded incident executor, serialized per worker). It runs synchronously inside ProcessOne today, which is fine while diagnostics is a local stub, but a real RPC to the agent would stall ingest and turn into ResourceExhausted for every agent. GPU state already reaches the CP via AgentTelemetry.artifacts in the meantime.
- implement submitdiagnosis
- CP ensure submitdiagnosis throws unimplemented, including in agent
- rename triggerdiagnostics
- SDC on busy GPUs: CP directive to run/rerun an SDC scan on demand, triggered by the k8s controller during a maintenance drain (busy GPUs are never idle long enough today).


INCIDENT REPORT
=====

*****- send virtual GPU ID through to the incident report: the agent sends physical GPU, MIG and vGPU UUIDs, and the CP keeps GPU + MIG UUIDs (GPURef), but it drops vgpu_instances, so vGPU IDs never reach the composer
*****- node ID and CP ID in the incident report (node ID matters in case the pod is rescheduled, which can make the workerID useless): node_id reaches the composer prompt (GPU STATE CONTEXT block) but isn't one of the Context Data fields Key Details must list, and the validator doesn't check it, so it's up to the LLM. CP ID is only in the event envelope (producer: aegis-control-plane/<id>) and the composer never reads it
- Telemetry Snapshot (The Lead-Up)
A brief table or summary of the metrics exactly before the crash. Elite teams don't just want to know it crashed; they want to see the slope.
- ensure sections a pre-fix incident report should contain according to industry standard used by elite teams, is followed
- "Auto-Recovered Metadata"
- synth incident report
- todo: incident report gen thunderingherd due to multiple related GPU(can be virtual) failures. 
Normally agent running as daemonset signifies GPU failure events will not be correlated, but this is not true 
considering the underlying GPU to node configurations e.g. The "MIG" (Multi-Instance GPU) Scenario OR multiple 
GPUs sharing the same cooling fan. Also multiple agents being unreachable at once maybe due to undelying k8s issue, 
but aegis should be k8s agnostic
- incident report coalescing maybe by virtual and physical GPU ID and node ID, multiple errorType of same worker, or more...
  > assessment: rules now run per GPU and incidents carry node_id + gpu {uuid, pci_bus_id, mig_uuids}, but FSM keys are still worker:failure_type, so a second GPU with the same failure on the same worker is deduplicated into the first incident (its GPU is not named). Coalescing/fan-out by GPU is still open.


REMEDIATION / K8S CONTROLLER
=====

***** - ascertain if some GPU failure types should kill/cordon the OS(pod in k8s) the agent is running in, although already the OS might be configured to kill/cordon itself if the GPU enters certain error states
- incident payload: deterministic recommended_action (none/investigate/drain_node/quarantine_gpu) for the k8s controller.
- CP autoremediation & k8s controller/op


HEALTH CHECKS AND DEBUG-ONLY ENDPOINTS
=====

*****- CP grpc refelction only in debug
*****- ensure testing endpoints across services are only active in debug mode
*****- ensure all services have health check
*****- improve quality of all health check services
- ensure silent errors are not causing k8s restarts e.g. kafka seems to restart often
- ensure kafka consumers connect in an infinite loop OR ensure liveness check return err if consumer lost connection with broker. WHich ever is better
- Resolve Kafka-Go Deadlocks & Enrich Health Checks: The `aegis-sink` and CP can hang silently because `kafka-go`'s default `ReadMessage` blocks indefinitely without TCP KeepAlives enabled. When Tilt or K8s rebuilds Kafka, the Kubernetes networking layer drops the connection silently, leaving consumers holding a half-open "dead" TCP socket. Solution: 1) Inject a `kafka.Dialer` with `Timeout: 10s` and `KeepAlive: 30s` into the `ReaderConfig` to force the OS to drop dead connections. 2) Update `infra/helm/aegis/templates/apps.yaml` to ensure all four Aegis services (agent, composer, cp, sink) have native `livenessProbe` and `readinessProbe` definitions.
- keepalives where necessary?


LOGGING AND OBSERVABILITY
=====

*****- reflect new IDs in log msgs
- ensure logging used everywhere and clear log entry context at start of a core process(e.g. telemetry received). Also prepend ID e.g. workerID, CP_ID for all aegis svcs
- composer: uvicorn's own log lines (startup, errors, HTTP access) bypass pylogger and use uvicorn's format, breaking the one-log-format rule in agents.md. `__main__` runs `uvicorn.run` with uvicorn's default log config; its `logging.basicConfig` is dead (pylogger replaces the root handlers on import). Run uvicorn with `log_config=None`, send `uvicorn`, `uvicorn.error` and `uvicorn.access` through pylogger with a component/event (e.g. `HTTP` / `ACCESS`), and drop the `basicConfig`.
- combine log print in array loop into one log if possible for better log clarity e.g. watchdog loop could combine multiple errType checks into one log
- log effective(pass param or fallback(if missing or err)) env param across aegis services
- todo: ensure proper use of corrID generated by gpu collector
  > assessment: the C++ agent sends `<worker>-<seq>` (or the /simulate forced id). Missed-heartbeat incidents still get `corr-sys-<nanos>`: ExpireHeartbeats passes "" to MissedHeartbeat, breaking the chain back to the agent's last sample. Fix: keep the last correlation id in the tracker/window and pass it.
- metrics exporter: the aegis_fsm_* names are only a `metric` field on log lines, nothing exports counters
- todo: use Otel


CONTROL PLANE (DETECTION, TRACKER, RING)
=====

*****- stop CP if any critical goroutine(e.g. membershipLoop) ends?
- use waitGroup for control loops and other important areas
- protect various interval timers(e.g. for various loops in main.go) from compute delay to ensure they are steady

- detection returns the first matching rule per sample, so a concurrent fault (e.g. ecc_burst during a sustained gpu_overheat) only shows up once the first one stops matching. README said they run independently
- CP: configurable rule thresholds; per-GPU thermal threshold from the NVML slowdown temperature (in the state dump) instead of a flat 85C.
- CP: standalone XID rule (XID 13/31/43/79...); today XIDs only corroborate SDC and drive gpu_lost.

- CP: evict tracker entries and windows for workers this replica no longer owns.
- validate cp.windows[workerID] objects, it does not seem to be used yet and it keep adding objects which can lead to memory leak
  > assessment (C++ agent rewrite): windows are used (sustained rules, per-worker artifact cache). They are deleted on missed-heartbeat expiry and now also on a graceful SHUTTING_DOWN, with a tracker tombstone so a late sample can't recreate one. Still leaks for workers whose ownership moved to another CP replica (no eviction on ownership loss) -> see FUTURE TODO.
- tracker saves an array of workers and also has a priority queue containing worker info. This seems too stateful and could contain stale worker data because k8s could restart worker(deamonsets) with a different podname at anytime and the tracker will not know. This can cause unnecessary missed heartbeat events/fsm for deliberately(manually or by k8s) deleted pods. Hashring is safe from this, because it does not store workerID, it only stores CP data and it constantly rebuilds the hashring with redis leases refreshed by CP. Redirect could be watched to purge those states but that might not be enough
  > assessment: with worker_id = pod instance this got worse (every rollout retires IDs). Fixed for graceful exits: the agent sends lifecycle=SHUTTING_DOWN on SIGTERM and the CP Forget()s the worker with a tombstone (late samples received before the goodbye are ignored). Still open: crash-deleted pods (one missed_heartbeat each, which is correct, then the entry stays SUSPECTED forever) and entries a CP keeps after losing ownership of a worker.
- track.Observe need some cleanup, it always set WorkerHealthy while the agent might even be in a bad state
- implement Phi (φ) Accrual Failure Detector in CP tracker for a more robust, dynamically scaling jitter/tolerance heartbeat(for missed heartbeat event) calculation instead of a hardcoded expiry window.
- is heap not enough to store worker state?
- O(1) defeated by O(N) search (e.g. for generation validation)

- IMPORTANT: consistent hash type?
- getWorkerForCP Memoization
- cant UpdateRing currentRing locking be replaced with channels
  > assessment: the real problem was ExpireHeartbeats reading cp.ring without the lock (data race, caught by a -race test) and is fixed by using currentRing(). A mutex around a pointer swap is the simplest correct thing here; channels would add a goroutine without buying anything.
////// - prefix hashring DB lease keys with "aegis:" and exclude the hashring DB lease keys from wipe_infra_state
- CRITICAL: use redis unlink/scan instead of DEL/KEYS. But recall the former is unusable when synchronous exec flow is required to avoid race conditions


KAFKA
=====

- Kafka consumers that start before their topics have partitions never get any (seen on a fresh `make tilt-gpu-mock-up`: aegis-cp-fsm-group and aegis-sink-workers were Stable with members but no assignments, so incident reports sat in aegis.report.generated until the CP and sink pods were restarted). kafka-go only re-reads partitions with `WatchPartitionChanges`; set it on the FSM and sink readers, or gate their start on the topics existing.
- Pass explicit "Key" of grabbing workerID. Because some kafka client does have a workerID they simply pass nonWorkerID value to it. Bad pattern
- seems CP does not create a complete kafka envelope, fix and ensure(in intg and unit tests also) the composer sends all data to composer
- also ensure contract between all kafka producer and consumer, also have types file shared between services and tests files, and remove redundant types
- explicitly add `failure_type` into Composer's `aegis.report.generated` payload, and fix the `causation_id` mapping to bypass expensive `ListActiveWorkerStates` fallback. The CP's events carry `causation_id = <worker_id>:<failure_type>` and handleReportGenerated tries to read that back (fsm_consumer.go:84-90), but the composer sets it to the source event_id (composer/service.py:70) and sends no failure_type, so every report.generated takes the full scan (:92-103). Delivery results have neither, so they always scan too (:203-212).
- ensure just enough info is sent between services(e.g. agent sends object that includes old telemetry and logs) to save bandwidth
- tombstone feature in composer and sink to avoid those services processing staleevents and sending obsolete notification. But without concepts(e.g. FSM) from CP bleeding into those services i.e. they should know little and avoid being too stateful.

- [ ] infra: Adjust `/infra` and other workflow code (e.g. Helm values, python scripts) for `AEGIS_TOPIC_REPORT_GENERATED`, `AEGIS_TOPIC_DELIVERY_STATUS`, and `AEGIS_TOPIC_DELIVERY_DLQ` environment variables.
- parameterize eventTypes and topics 
- ensure all kafka topics are parameterized
- avoid hardcoding config fields in intg e.g. kafka topics
- aegis.report.delivery.retry and aegis.report.delivery.requested are declared but nothing uses them (sink retries in-process)


COMPOSER
=====

- composer crash loop (services/composer/kafka_app.py): json.loads at :66 sits outside the inner try, and the outer try only has a finally (:108-110), so a malformed message ends the consumer task -> /health 503 (api.py:54-60) -> restart -> same uncommitted message. Separately, LLM or publish errors retry the same message every 5s with no limit (:76-107), which blocks the partition. Fix: parse inside the try and commit (log it, maybe DLQ it) a malformed message; give the retry a backoff and a give-up path
- allow complete prompt to be specified as a env arg in composer, if not fall back to current composer prompt generation
- prompt overrides through the chart: AEGIS_COMPOSER_*_PROMPT hard-coded to "", no volume for the prompts dir


SINK
=====

- sink idempotency (sink/internal/delivery/delivery.go): `seen` is set at :62, before the status is published at :97. If that publish fails, the retry loop (sink/main.go:174-182) gets duplicate_skipped with a nil error and commits, so no status ever goes out and the FSM sits in DELIVERY_IN_PROGRESS. Same when every sink failed: the `dlq` result goes out on the same call (delivery.go:86-99), so a failed DLQ publish (after the publisher's own 10 x 500ms, sink/internal/kafka/kafka.go:44-54) loses it too. `seen` is also per pod and in memory, so a restarted pod (or another one after a rebalance) delivers the same report again: a second file, a second email. Fix: keep the result per incident and re-publish it on a duplicate instead of skipping. The cross-pod/restart part is the "should sink delivery.Worker.seen map be replaced with redis?" and "enforce file/email sink idempotency" items
- should sink delivery.Worker.seen map be replaced with redis?
- fix(sink,agent): enforce file/email sink idempotency and uuidv4 correlation IDs
////// - refactor sink service to use two in-process Kafka consumer instances with separate group IDs (e.g., `aegis-sink-file` and `aegis-sink-email`) instead of a composite program loop over sink adapters. Weakness of current program loop: a failure or timeout in an external dependency (like SMTP email) prevents clean offset commitment, causing duplicate file sink writes on retry and coupling independent destinations into a single failure domain.
- email: only artifact lines are capped at 512 bytes, LLM prose isn't, and the body isn't QP-encoded (SMTP 998-char line limit)
- ensure aegis works with real email server


LLM
=====

- hint in readme that OLLAMA_MODEL docker arg can be changed to cache a model in a dockerlayer and if possible provide more friendly means to change it than going to docker file
?????- use PVC or similar(e.g. s3) means to load AI model instead of docker build or entryscript(to avoid data logistics or always redownloading)
?????- set llm:securityContext:runAsNonRoot: true and eliminate perm issues e.g. create user and create folder(./ollama) in dockerfile
- vLLM / KServe as tested backends, only Ollama is deployed (vLLM is just a fallback URL in llm_client.py)


HELM AND CONFIG
=====

- chart image defaults are `aegis-*:latest` (helm values.yaml:8,57,91,121,207), values-staging.yaml sets the same and the prod overlay doesn't override them, so a prod render ships `:latest`. Breaks the pin rule (agents.md:31, "never use latest"). Harmless under Tilt, it swaps in the images it builds
- published helm repo (README had `helm repo add aegis https://charts.aegis.io`)
- helm: heartbeat expiry 30s vs agent interval 15s (2x, README says >= 3x). Template fallbacks for the watchdog env (20/10/5) disagree with values.yaml (900/1020/120). They're at templates/apps.yaml:415-420 and only bite if values.yaml loses the keys, but then a 20s stuck threshold flags nearly every incident as stuck
- is it possible for intg kustomize overlay(which includes values yaml) to inherit local, in order to keep the code DRY?
- use helmCharts field
- ensure require env or get env are used at the right places project wide
- remove hardcoded configs including fallbacks(.urls ) that makes the program too forgiving instead of failing fast when the user has not provided config


LOCAL DEV
=====

- ensure local infra starts and works
- minikube / k3d support, it's Kind only
- adjusts kubelet stream timeout and remove reconnect scripts
- ensure make cmds only works locally to protect users
- all kubectl cmd should(maybe optional for tilefiles due to allow_contexts method call ) explicitly specify context for disaster prevention
- ensure cmd and instructions are platform agnostic


SCENARIO RUNNER (C++ agent follow-ups; runner was not touched by the rewrite)
=====

- scenerio presentation improvement using print opcode(with colors) to let the observer know what to do

- [ ] map worker_id to `<namespace>--<pod>` (runner.py ~L284-293 still maps pod -> spec.nodeName, which was the old Python agent's worker_id)
- [ ] add `sdc` (POST /simulate, SYNTHETIC agents; needs AEGIS_SDC_INTERVAL_SECONDS/AEGIS_SDC_IDLE_WINDOW_SECONDS small) and `gpu_lost` scenarios
- [ ] GPU-MOCK scenarios: drive GPU faults with nvml-mock-ctl (`kubectl exec <agent-pod> -c gpu-mock-ctl -- nvml-mock-ctl fail --gpu 0 --mode lost`) instead of /simulate; /simulate rejects GPU modes when the data source is GPU-MOCK
- [ ] say AEGIS_TELEMETRY_DATA_SOURCE=SYNTHETIC instead of the deprecated MOCK alias
- [ ] the agent admin API now serves /ready as well; the runner's readiness polling can use it

- scenario runner advanced stages: Redis Split-Brain / CP Partitioning (test lease expiry) and Kafka Broker Drops (test producer retries)
- (continue_on_err: true) is questionable in some scenario yaml areas
- start server in various env(including prod) mode, watch stability and runner scenario runner(need to receive env=scenario param) against them
- improve scnerio runner with observability stack and query engines


TESTING
=====

- [ ] **Unified Infrastructure Polling (`ensure_infra.py`)**: Consolidate `ensure_test_infra.py` and `runner.py` polling logic into a single shared script. The script should use a hybrid approach: querying the Tilt API (`http://localhost:<tilt-port>/api/view`) to ensure Kubernetes workloads are fully built and `Ready`, AND using `check_port()` to guarantee that local `kubectl port-forward` sockets are actually open and accepting connections (since Tilt API only confirms the port-forward bash script is running, not that the port successfully bound).
- can infrastart logic be modularized across runner.py and ensure_test_infra.py?
- creating the test cluster runs `pkill tilt` and clear-tilt-ports kills every resilient-port-forward.sh, so both take down a running dev session. The pkill is `null_resource.tilt_restart_hook` (infra/terraform/local/main.tf:103-110), which fires on any new kind cluster in any workspace: `make test-tf-up` (ensure_test_infra.py:67) and `make scenario-tf-up` (scenario-runner/runner.py:142). The port-forward kill is clear_tilt_ports.py:69, called from ensure_test_infra.py:35,61,164 and runner.py:138,257. So a scenario run does it too
- add to ensure_test_infra, logic that checks if kafka and redis has grown enormously due to previous tests and then nukes it
- wipe-test-state can be renamed to wipe-infra-state to make it more general for test and non tests cases
- WipeTestState kafka json file cache, ensure it is discarded when topics.yaml is edited
- confirm WipeTestState method call passes the right args across all intg tests for perf reason or better still confirm if the method call is needed at all for each test function
- remove tiltinfra/makefile run from all intg test, they should be executed before all test runs 
- remove tiltinfra run from all intg test to remove complexity, it should be started manually before running the test.

- use any of kafka topic namespacing, separate kind cluster for test, test containers. And remove Payload Filtering and other unnecessary constructs
- remember reasoning: test integrity that test containers
- see if its better to replace kafka topic namespacing with test containers.
- use binary blackbox approach for composer, makefile might need to be modified to include main package
- add to todo: ensure all intg tests using binary blackbox approach or load unparameterized boostrap code
- ensure integration tests starts service as a subprocess, for production process parity.
- across services, move service files imported into blackbox binary based intg tests into common folder
- INTG TEST SPEED: in aegis services(especially CP), across intg test files, aegis cluster(i.e. intg direct run, not in k8s infra) can be started once. A testfile should not shut it down, other test files can check if it is already running and just use it.
- ensure all intg tests start the binary once

- CP intg: TestIntegration_Incident_FSMOutOfOrderDeferral fails when the whole incident package runs (passes alone; same at 18fc115, so it predates the C++ agent work). Early DELIVERED event never shows up as deferred, or GENERATED never fast-forwards: probably a consumer group / etcd prefix left over by an earlier test in the package.
  > assessment (2026-12-30): passed in two full package runs (`make test-control-plane-intg`, then the incident package alone), with and without the deferred-replay fence fix, so it didn't reproduce. The replay used to be fenced on report.delivery.status with report.generated's partition/offset, which can fail this test depending on offsets; that's fixed and pinned by ..._IgnoresDeliveryStatusFences. Close this if it stays green.
- TestIntegration_Incident_CorruptFSM_WatchdogAlert_And_Sharding and TestIntegration_Incident_FSMDeferredEventTimeout have some level of parity and can be kept DRY
- should TestIntegration_Incident_KafkaPublishFailureRollback cleanup grpc stream or does ctx handle it already?
- refactor `readExpectedEvents` in `server_integration_test.go` to scan expected topics concurrently instead of sequentially to drastically speed up CP integration tests.
- heartbeat tests
- priority queue tests(intg and unit), with varying agent timeout
- remove hardcoded text and literals in tests e.g. "Node failure suspected due to missed heartbeat min-heap expiry"
- remove composer unit tests error that exists in multiple commits
- ensure intg log prints are properly ordered
- remove sink http test skip()
- ensure intg tests confirm that other events aegis does not react to, are emitted
- also ensure tests code(especially init code) are DRY
- should go "-race" flag be used?
- test coverage tool
- e2e and chaos suites (tests/e2e, tests/chaos) and whatever was meant to write reports/integration and reports/chaos
- integrate lint and tests into dev commit/push workflow


MISC
=====

- validate app services are not bound to k8s e.g. using kubectl transitively or not
- at identifier instead of now
- move main to /cmd
- use New<StructName>() pattern throughout, avoid direct struct instantiation as much as possible
- self._attempt = 0
- tmp folder usage scoped
- rename /artifacts
