# Deployment

Built for K8s. We use Helm and Kustomize to spin up the standalone Aegis services alongside Kafka, Etcd, and an OpenAI-compatible LLM endpoint (Ollama in the local stack). We lean on Kubernetes for the boring stuff (DNS, scheduling, secrets, restarts) so Aegis code can focus entirely on shard routing, failure detection, state transitions, and correlation propagation.

## Helm, Kustomize, and Deployment Environments

Helm owns the reusable cloud chart under `infra/helm/aegis`. We employ a hybrid architecture where Kustomize orchestrates the rendering of the Helm chart for specific environments, located under `infra/kustomize/overlays/`. Terraform under `infra/terraform/local` is strictly optional and just provisions the local foundation; Aegis expects to deploy into an existing cluster without relying on Terraform.

### Engineering Judgment on Production Defaults
We keep Kustomize overlays for `local`, `dev`, `intg-test`, `staging`, `scenario` and `gpu-mock`, plus a `prod` skeleton. `local`, `dev` and `staging` have their own `values-<env>.yaml`; `intg-test`, `scenario` and `gpu-mock` reuse `values-local.yaml`. However, **we intentionally omit a default `values-prod.yaml` for production**.  
This is a conscious security and engineering decision to ensure that default configurations (such as weak passwords, open NodePorts, or debug modes) are never accidentally pushed to production. An engineer or an automated CI/CD pipeline must explicitly provide a hardened production values file to successfully deploy to production.

> [!WARNING]
> **SECURITY WARNING: DRY Kustomize & LoadRestrictionsNone**
> To keep our Helm configuration DRY across local environments, the `intg-test`, `scenario` and `gpu-mock` Kustomize overlays do not duplicate the massive `values-local.yaml` file. Instead, their `HelmChartInflationGenerator`s point to `valuesFile: ../local/values-local.yaml` and override specific fields (like `nodePorts`) using `valuesInline`. 
> Because they read a file outside their direct folder hierarchy, you MUST pass the `--load-restrictor LoadRestrictionsNone` flag to Kustomize to bypass the default security sandbox. 
> 
> **Yes, our `Tiltfile.infra` intentionally uses this flag.** That's fine because Aegis is a trusted, internal monorepo. **Do NOT add untrusted GitHub repository URLs or remote resources to any `kustomization.yaml` file in the `/infra` directory.** A malicious remote resource could exploit `LoadRestrictionsNone` to read arbitrary files (like SSH keys or AWS credentials) from your developer machine during a local `tilt up`.

## Usage Guides

The infrastructure deployment instructions are split into two categories:

### 1. Development Use Case

For active development, contributing, and testing against the source repository, we use a combination of Terraform, Tilt, and Kustomize to orchestrate the Helm chart across environments.

**Local Development (with Live Updates)**:
We use a wrapper command that first provisions the local Kind cluster via Terraform and then attaches Tilt for live updates (more in [development.md](development.md)).
```sh
make dev-up
```

**Manual Local Deployment**:
```sh
kustomize build --enable-helm infra/kustomize/overlays/local | kubectl apply -f -
```
**Development & Staging Environments**:
```sh
kustomize build --enable-helm infra/kustomize/overlays/dev | kubectl apply -f -
# OR
kustomize build --enable-helm infra/kustomize/overlays/staging | kubectl apply -f -
```
**Production Kustomize Deployment**:
Since there are no default production values, supply your own `values-prod.yaml` first:
```sh
cat <<EOF > infra/kustomize/overlays/prod/values-prod.yaml
# Production overrides go here
EOF
kustomize build --enable-helm infra/kustomize/overlays/prod | kubectl apply -f -
```

### 2. Deployment Use Case

The chart isn't published to a Helm repository, so install it straight from the repo:

1. Create your hardened `values-prod.yaml` securely. The chart's image defaults (`aegis-<service>:latest`) are the locally built images, so point each service's `image` at images you've pushed.

2. Deploy the chart to your cluster:
```sh
helm install aegis-production infra/helm/aegis --namespace aegis-system --create-namespace -f values-prod.yaml
```
