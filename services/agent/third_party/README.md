# Vendored headers

Headers only; the libraries are loaded at runtime with `dlopen`, so nothing here is linked.

| Path | Source | Version / date | Licence |
|---|---|---|---|
| `nvml/nvml.h` | NVIDIA CUDA redist `cuda_nvml_dev-linux-x86_64-13.4.92-archive` | NVML 13.4.92, published 2026-09-11 | `nvml/LICENSE` (NVIDIA) |
| `dcgm/*.h` | github.com/NVIDIA/DCGM, tag `v4.7.0`, `dcgmlib/` | DCGM 4.7.0 (2026-10-21) | `dcgm/LICENSE` (Apache-2.0) |

The NVML header is the official one (handles are plain pointers), not go-nvml's copy, which
wraps every handle in a struct for cgo.
