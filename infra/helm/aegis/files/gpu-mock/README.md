# GPU-MOCK profile

The simulated node used when `agent.gpuMock.enabled=true` (kind, `make tilt-gpu-mock-up`) and by
the agent's black-box tests (`make test-agent-intg`). It is nvml-mock's own data, not ours:

- `config.yaml`: rendered by the nvml-mock 0.6.0 chart
  (`oci://ghcr.io/nvidia/k8s-test-infra/chart/nvml-mock`, digest
  `sha256:173ed1d79f7a3886214552e38a2d8029e4724546a0c9276a89e6cf578f0c5ca7`) with
  `gpu.profile=h100 gpu.mig.enabled=true gpu.mig.gpuInstances[0]={profile: 1g.10gb, count: 2}`.
  8x H100 80GB HBM3, each split into two 1g.10gb MIG instances, driver 580.65.06.
- `mig-profiles.yaml`: the chart's `profiles/mig/h100.yaml` (H100 MIG partition table).

To regenerate, `helm template` the chart with the values above and copy `config.yaml` out of the
`<release>-nvml-mock` ConfigMap. Both files come from NVIDIA/k8s-test-infra, Apache-2.0.

The library itself (`libnvidia-ml.so.1`) and `nvml-mock-ctl` are copied out of the pinned
`ghcr.io/nvidia/nvml-mock:0.6.0` image at deploy/test time; nothing NVIDIA-built is checked in here.
