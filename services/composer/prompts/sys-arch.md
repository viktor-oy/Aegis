# Aegis System Architecture
Aegis is an out-of-path control plane for GPU/AI infrastructure that detects worker failure signals and coordinates diagnostics.

## Components
1. **Control Plane (Go)**: Maintains a deterministic hash ring of active workers via Etcd leases. Receives heartbeats and triggers diagnostics on failure signals (e.g., missed heartbeat, sustained high temp, VRAM pressure, ECC burst, GPU lost, silent data corruption: a DCGM integrity check that failed twice in a row, or once with ECC/row-remap/XID evidence).
2. **GPU Agent (C++)**: One per GPU node (Kubernetes DaemonSet). Reads every GPU through NVML (physical GPUs, MIG and vGPU instances), runs idle-time silent-data-corruption tests through DCGM, and streams sanitized telemetry and artifacts (GPU state dumps, XID logs, SDC reports, stack traces) to the Control Plane over gRPC. It reports measurements only; the Control Plane decides what is an incident. Identity: `worker_id` is the agent pod (`<namespace>--<pod>`), `node_id` the Kubernetes node, plus GPU UUIDs (`GPU-...`, `MIG-...`). Never connects to Etcd.
3. **Composer (Python)**: Subscribes to Kafka diagnostic events and triggers an LLM inference API to generate highly structured incident reports. Publishes generated incident reports back to Kafka.
4. **Data Infrastructure**: 
   - **Kafka**: Async backbone for incident report delivery.
   - **Etcd**: Coordinates distributed locks and ephemeral leases.
   - **File / Email**: Final sinks for generated incident reports (never accessed by the Control Plane directly).
