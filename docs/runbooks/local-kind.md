# Local Kubernetes Validation Runbook

1. Ensure toolchains are installed and active via mise.
2. Create a local cluster:

   ```sh
   make tf-up
   ```

3. Start Tilt:

   ```sh
   tilt up
   ```

4. Watch:

   ```sh
   kubectl -n aegis-system get pods
   kubectl -n aegis-system logs deploy/aegis-control-plane
   ```

5. Trigger a failure.
   - Default stack (`SYNTHETIC` agents): set the agent simulation mode to `overheat`, `vram_pressure`, `ecc_burst`, `latency_spike`, `model_crash` or `sdc` (`POST /simulate` on the agent's admin port, or `agent.simulationMode` in the values).
   - Simulated GPUs: start with `make tilt-gpu-mock-up` instead of `tilt up`, then inject faults with nvml-mock's own CLI, e.g. `make gpu-mock-ctl ARGS="fail --gpu 0 --mode lost"` or `make gpu-mock-ctl ARGS="temp --gpu 3 95"`.

6. Inspect artifacts:

   ```sh
   ls reports/integration
   ls reports/chaos
   ```

## Notes

Local Kind validates cloud-style manifests. Do not add Docker Compose as the primary runtime. Use Tilt live updates for service code and keep stateful dependencies running across app edits.
