#!/usr/bin/env python3
import argparse
import asyncio
import datetime
import json
import logging
import os
import random
import subprocess
import sys
import time
import urllib.parse
from contextlib import contextmanager
from typing import Any, Callable, Iterator, Optional

import httpx
import yaml

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.abspath(os.path.join(SCRIPT_DIR, "..", ".."))
sys.path.insert(0, os.path.dirname(SCRIPT_DIR))
from ensure_infra import wait_for_infra  # noqa: E402

with open(os.path.join(SCRIPT_DIR, "..", "ports.json")) as f:
    PORTS = json.load(f)["scenario"]

KIND_CLUSTER_NAME = "aegis-scenario"
KUBE_CONTEXT = f"kind-{KIND_CLUSTER_NAME}"
NAMESPACE = "aegis-system"
KUBECTL = ["mise", "exec", "--", "kubectl", "--context", KUBE_CONTEXT, "-n", NAMESPACE]
TILT_URL = f"http://localhost:{PORTS['tilt']}"


def print_tilt_link_if_needed(action: dict, run_logger: logging.Logger) -> None:
    tilt_regex = action.get("show_urls_with_regex")
    if not tilt_regex:
        return

    # every Aegis log line carries [instance_id]; the agent's is <namespace>--<pod>
    base_regex = r"\[[^\]]*aegis-(agent|control-plane|composer|sink)[^\]]*\]"
    final_regex = f"/{base_regex}.*({tilt_regex})/"
    encoded_query = urllib.parse.quote_plus(final_regex)
    run_logger.info(f"Hint: \033[1;36mView ALL logs at {TILT_URL}/r/(all)/overview\033[0m (useful for debugging)")
    run_logger.info(f"Hint: \033[1;36mView FILTERED scenario logs at {TILT_URL}/r/(all)/overview?term={encoded_query}\033[0m")
    run_logger.info("      (The filtered view removes unnecessary logs for clear observation of the scenario execution)")
    run_logger.info(f"Hint: \033[1;36mView emails in Mailpit at http://localhost:{PORTS['mailpit_http']}/\033[0m")

log_file_path = f"/tmp/aegis_scenario_runner_{datetime.datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

# Root logger captures everything and writes to file
root_logger = logging.getLogger()
root_logger.setLevel(logging.DEBUG)

file_handler = logging.FileHandler(log_file_path)
file_handler.setLevel(logging.DEBUG)
file_formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s", datefmt="%H:%M:%S")
file_handler.setFormatter(file_formatter)
root_logger.addHandler(file_handler)

# Console handler filters out verbose aiokafka/kafka logs and debug logs
class ConsoleFilter(logging.Filter):
    def filter(self, record):
        if record.name.startswith("aiokafka") or record.name.startswith("kafka") or record.name.startswith("urllib3") or record.name.startswith("httpx"):
            return record.levelno >= logging.ERROR
        return True

console_handler = logging.StreamHandler(sys.stdout)
console_handler.setLevel(logging.INFO)
console_formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", datefmt="%H:%M:%S")
console_handler.setFormatter(console_formatter)
console_handler.addFilter(ConsoleFilter())
root_logger.addHandler(console_handler)

logger = logging.getLogger("scenario_runner")
logger.info(f"\033[1;36m[LOGGING] All logs (including suppressed Kafka logs) are being saved to: \033[4m{log_file_path}\033[0m")


def run_cmd(cmd: list[str], env: Optional[dict[str, str]] = None, check: bool = True, silent: bool = False) -> subprocess.CompletedProcess[str]:
    # output goes to the debug log file to keep the console clean
    result = subprocess.run(cmd, env=env, check=False, capture_output=True, text=True)
    cmd_name = os.path.basename(cmd[0]) if cmd else "cmd"

    if result.stdout:
        for line in result.stdout.strip().split("\n"):
            logger.debug(f"[{cmd_name}] {line}")

    if result.stderr:
        for line in result.stderr.strip().split("\n"):
            if result.returncode != 0 and not silent:
                logger.error(f"[{cmd_name}] {line}")
            else:
                logger.debug(f"[{cmd_name}] {line}")

    if check and result.returncode != 0:
        raise subprocess.CalledProcessError(result.returncode, cmd, output=result.stdout, stderr=result.stderr)

    return result


def kubectl(*args: str, check: bool = True, silent: bool = False) -> subprocess.CompletedProcess[str]:
    return run_cmd(KUBECTL + list(args), check=check, silent=silent)


def apply_scenario_infra(node_count: int, cp_count: int, sink_count: int, composer_count: int, config: dict) -> None:
    overlay_dir = os.path.join(PROJECT_ROOT, ".scenario-overlay")
    os.makedirs(overlay_dir, exist_ok=True)

    last_node_count_file = os.path.join(overlay_dir, "last_node_count")
    last_node_count = 0
    if os.path.exists(last_node_count_file):
        with open(last_node_count_file, "r") as f:
            try:
                last_node_count = int(f.read().strip())
            except ValueError:
                pass

    tilt_is_healthy = False
    try:
        resp = httpx.get(f"{TILT_URL}/api/view", timeout=2.0)
        tilt_is_healthy = resp.status_code == 200
    except httpx.RequestError:
        pass

    cluster_check = run_cmd(["mise", "exec", "--", "kind", "get", "clusters"], check=False)
    cluster_exists = KIND_CLUSTER_NAME in cluster_check.stdout.split()

    clear_env = os.environ.copy()
    clear_env["AEGIS_KUBE_CONTEXT"] = KUBE_CONTEXT

    if not tilt_is_healthy or last_node_count != node_count or not cluster_exists:
        if last_node_count != node_count and tilt_is_healthy:
            logger.warning(f"Node count changed from {last_node_count} to {node_count}. The cluster will be recreated. Terminating old Tilt daemon...")
        elif not cluster_exists and tilt_is_healthy:
            logger.warning(f"Cluster '{KIND_CLUSTER_NAME}' does not exist (likely deleted). Terminating old Tilt daemon...")
        elif not tilt_is_healthy:
            logger.info(f"Tilt HTTP server is unreachable or dead. Ensuring port {PORTS['tilt']} is cleared of zombie processes...")

        run_cmd(["make", "clear-tilt-ports"], env=clear_env, check=False)
        tilt_is_healthy = False

    logger.info(f"Provisioning scenario infrastructure via Terraform (Nodes={node_count})...")
    run_cmd(["make", "scenario-tf-up", f"NODE_COUNT={node_count}"], check=True)

    if last_node_count != node_count:
        with open(last_node_count_file, "w") as f:
            f.write(str(node_count))

    logger.info(f"Applying dynamic workloads via Tilt (CP={cp_count}, Sink={sink_count}, Composer={composer_count})...")

    kustomization_yaml = f"""
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - ../infra/kustomize/overlays/scenario
replicas:
  - name: aegis-control-plane
    count: {cp_count}
  - name: aegis-sink
    count: {sink_count}
  - name: aegis-composer
    count: {composer_count}
"""

    env_overrides = config.get("env_overrides", [])
    if env_overrides:
        kustomization_yaml += "patches:\n"

    patched_targets = []
    for override in env_overrides:
        target = override.get("target", "")
        if "/" not in target:
            continue
        patched_targets.append(target)
        target_kind, target_name = target.split("/", 1)
        envs = override.get("envs", {})

        patch_str = f"""apiVersion: apps/v1
kind: {target_kind}
metadata:
  name: {target_name}
spec:
  template:
    spec:
      containers:
        - name: {target_name}
          env:
"""
        for k, v in envs.items():
            patch_str += f"""            - name: {k}
              value: "{v}"
"""
        # Indent the patch_str to fit inside Kustomization patches block
        indented_patch = "\n".join(["      " + line for line in patch_str.strip().split("\n")])
        kustomization_yaml += f"""  - target:
      kind: {target_kind}
      name: {target_name}
    patch: |-
{indented_patch}
"""

    kust_file = os.path.join(overlay_dir, "kustomization.yaml")
    write_kust = True
    if os.path.exists(kust_file):
        with open(kust_file, "r") as f:
            if f.read() == kustomization_yaml:
                write_kust = False

    if write_kust:
        with open(kust_file, "w") as f:
            f.write(kustomization_yaml)

    if not tilt_is_healthy:
        logger.info("Starting Tilt daemon in the background...")
        env = os.environ.copy()
        env["AEGIS_ENV"] = "scenario"
        env["AEGIS_KUSTOMIZE_OVERLAY"] = overlay_dir

        tilt_log_path = "/tmp/aegis_scenario_tilt.log"
        tilt_log = open(tilt_log_path, "w")

        subprocess.Popen(
            ["mise", "exec", "--", "tilt", "up", "--port", str(PORTS["tilt"]), "--context", KUBE_CONTEXT, "-f", "Tiltfile", "--stream=true"],
            env=env,
            stdout=tilt_log,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            start_new_session=True
        )
    else:
        logger.info("Tilt is already running. Updates will be hot-reloaded automatically.")
        time.sleep(8) # Wait for Tilt to detect file changes and apply manifests to K8s

    try:
        logger.info("Polling Tilt API and local sockets to ensure all resources are fully built, deployed, and bound...")
        logger.info("Note: This can take a few minutes if Tilt is building images from scratch. Please be patient!")
        logger.info(f"      You can monitor the build progress at \033[1;36m{TILT_URL}\033[0m")
        logger.info(f"      You can monitor the pods by running \033[1;36mkubectl get pods -n {NAMESPACE} --context={KUBE_CONTEXT}\033[0m")
        logger.warning(f"\033[33mNote: If this polling step hangs, check the Tilt UI at {TILT_URL} to ensure there are no build errors (e.g., Docker build failures).\033[0m")

        # a cold agent image build (vcpkg compiles gRPC) can take 30+ minutes
        if not wait_for_infra("scenario", timeout_seconds=2400, logger=logger):
            raise Exception("Timeout waiting for Tilt resources and local sockets to become ready!")

        if patched_targets:
            logger.info("Waiting for patched workloads to complete rollout (to prevent race conditions with old pods)...")
            for target in patched_targets:
                logger.info(f"Checking rollout status for {target}...")
                kubectl("rollout", "status", target, "--timeout=120s")

        logger.info("Waiting for all active pods to reach Ready state...")
        kubectl("wait", "--for=condition=ready", "pod", "--all", "--timeout=300s")
        logger.info("All workloads are fully synchronized and healthy.")

    except Exception as e:
        logger.error(f"Error during infrastructure setup: {e}")
        logger.error("Clearing test infrastructure so it restarts cleanly on the next run...")
        run_cmd(["make", "clear-tilt-ports"], env=clear_env, check=False)

        # Nuke the entire K8s cluster to ensure a clean slate. Sometimes race conditions
        # cause Tilt API calls in wait_for_infra to hang until timeout because a particular
        # Tilt resource is not responding due to the underlying k8s resource state being corrupted.
        logger.error("Nuking the K8s namespace to clear potentially corrupted state...")
        run_cmd(["make", "k8s-kill-scenario"], env=clear_env, check=False)
        sys.exit(1)


def get_agent_workers() -> dict[str, str]:
    """Maps each running agent pod to its worker ID."""
    data = json.loads(kubectl("get", "pods", "-l", "app.kubernetes.io/component=agent", "-o", "json").stdout)
    workers = {}
    for item in data.get("items", []):
        if "deletionTimestamp" not in item["metadata"]:
            pod_name = item["metadata"]["name"]
            # the chart's default agent.workerIdFormat
            workers[pod_name] = f"{NAMESPACE}--{pod_name}"
    return workers


@contextmanager
def port_forward(pod_name: str, local_port: int, remote_port: int = 8080) -> Iterator[None]:
    logger.debug(f"Starting port-forward for {pod_name} ({local_port}:{remote_port})")
    cmd = KUBECTL + ["port-forward", f"pod/{pod_name}", f"{local_port}:{remote_port}"]
    process = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        yield
    finally:
        logger.debug(f"Terminating port-forward for {pod_name}")
        process.terminate()
        process.wait()


def inject_fault(pod_name: str, mode: str, correlation_id: Optional[str] = None) -> None:
    local_port = random.randint(30000, 40000)
    payload = {"mode": mode}
    if correlation_id:
        payload["correlation_id"] = correlation_id

    with port_forward(pod_name, local_port):
        url = f"http://localhost:{local_port}/simulate"
        deadline = time.time() + 10
        while True:
            try:
                resp = httpx.post(url, json=payload, timeout=5.0)
                break
            except httpx.TransportError:
                # port-forward not listening yet
                if time.time() >= deadline:
                    raise
                time.sleep(0.5)
        if resp.status_code != 200:
            raise RuntimeError(f"Agent {pod_name} rejected mode '{mode}' ({resp.status_code}): {resp.text}")
        logger.info(f"Successfully injected '{mode}' into {pod_name}")


def get_fsm_state(worker_id: str, error_type: str) -> Optional[dict[str, Any]]:
    res = kubectl("exec", "aegis-etcd-0", "--", "etcdctl", "get", f"aegis:cp:state:worker:{worker_id}:{error_type}", "--print-value-only", check=False)
    if res.returncode != 0 or not res.stdout.strip():
        return None
    try:
        return json.loads(res.stdout.strip())
    except json.JSONDecodeError:
        return None


def wait_for_fsm(worker_id: str, error_type: str, timeout_ms: int, what: str, match: Callable[[dict[str, Any]], bool]) -> dict[str, Any]:
    deadline = time.time() + timeout_ms / 1000.0
    last = None
    while True:
        last = get_fsm_state(worker_id, error_type) or last
        if last and match(last):
            return last
        if time.time() >= deadline:
            seen = last.get("current_state") if last else "no FSM"
            raise RuntimeError(f"Timeout waiting for {what} on worker '{worker_id}' ({error_type}); last seen: {seen}")
        time.sleep(0.5)


def wait_for_fsm_creation(worker_id: str, error_type: str, correlation_id: Optional[str], timeout_ms: int) -> str:
    # a missed heartbeat has no sample to carry our correlation_id, so the CP makes its own
    state = wait_for_fsm(worker_id, error_type, timeout_ms, "FSM creation",
                         lambda s: bool(s.get("incident_id")) and (correlation_id is None or s.get("correlation_id") == correlation_id))
    return state["incident_id"]


async def kafka_produce_message(topic: str, correlation_id: str, payload: dict) -> None:
    from aiokafka import AIOKafkaProducer

    producer = AIOKafkaProducer(bootstrap_servers=f"localhost:{PORTS['kafka_bootstrap']}")
    await producer.start()

    try:
        payload["correlation_id"] = correlation_id
        await producer.send_and_wait(topic, json.dumps(payload).encode("utf-8"))
        logger.info(f"Published forged message to {topic} with correlation_id '{correlation_id}'")
    finally:
        await producer.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Aegis Scenario Runner")
    parser.add_argument("--file", type=str, required=True, help="Path to scenario YAML file")
    parser.add_argument("--verbose", "-v", action="store_true", help="Show all debug, subprocess, and verbose logs in the console")
    args = parser.parse_args()

    if args.verbose:
        console_handler.setLevel(logging.DEBUG)
        for filter_obj in console_handler.filters[:]:
            if isinstance(filter_obj, ConsoleFilter):
                console_handler.removeFilter(filter_obj)
        logger.debug("Verbose logging enabled")

    # Ensure the file path is absolute before we change directory
    scenario_file = os.path.abspath(args.file)

    # Make, Tilt and Terraform all run from the project root
    os.chdir(PROJECT_ROOT)

    with open(scenario_file, "r") as f:
        scenario = yaml.safe_load(f)

    logger.info(f"Loaded scenario: {scenario.get('name', 'Unknown')}")
    run_scenario(scenario, args.verbose)


def run_scenario(scenario_def: dict, verbose: bool) -> None:
    cluster = scenario_def.get("cluster", {})
    resources = cluster.get("resources", {})
    config = cluster.get("config", {})
    chain = scenario_def.get("chain", [])

    node_count = resources.get("node", {}).get("count", 1)
    aegis_cp_count = resources.get("cp", {}).get("count", 1)
    sink_count = resources.get("sink", {}).get("count", 1)
    composer_count = resources.get("composer", {}).get("count", 1)

    # 1. Validation
    # kind keeps workloads off its control-plane node once there are workers
    agent_count = node_count - 1 if node_count > 1 else 1
    for stage in chain:
        if stage.get("action") == "inject_fault":
            target_count = stage.get("target_count", 0)
            if target_count > agent_count:
                logger.error(f"Validation failed: target_count ({target_count}) exceeds the agent count ({agent_count}) of a {node_count}-node cluster.")
                sys.exit(1)

    # 2. Infrastructure Staging
    apply_scenario_infra(node_count, aegis_cp_count, sink_count, composer_count, config)

    # 3. Agent Discovery & State
    logger.info("Waiting for 5 seconds to allow infrastructure to fully stabilize before discovering agents...")
    time.sleep(5)

    agent_workers = get_agent_workers()
    if not agent_workers:
        logger.error("No agent pods found in the cluster. Are they still pending?")
        sys.exit(1)

    logger.info(f"Discovered {len(agent_workers)} active agent pods.")

    # an interrupted run can leave an agent faulty, and it would keep raising incidents
    logger.info("Resetting every agent to normal mode...")
    for pod in agent_workers:
        inject_fault(pod, "normal")

    logger.info("Flushing Etcd to ensure a clean slate for the scenario (removing old incidents/deferrals)...")
    kubectl("exec", "aegis-etcd-0", "--", "etcdctl", "del", "aegis:cp:state:", "--prefix")

    stage_groups: dict[str, list[str]] = {}
    stage_correlation_ids: dict[str, str] = {}
    executed_stages: set[str] = set()

    # 4. Execution Loop

    aborting = False
    for idx, stage in enumerate(chain):
        action = stage.get("action")

        stage_id = stage.get("stage_id")
        if not stage_id:
            stage_id = f"stage_{idx}"
            stage["stage_id"] = stage_id

        always_run = stage.get("always_run", False)
        always_run_depends_on = stage.get("always_run_depends_on")
        continue_on_err = stage.get("continue_on_err", False)

        if aborting and not always_run:
            continue

        if always_run_depends_on and always_run_depends_on not in executed_stages:
            logger.debug(f"[Stage {idx}] Skipping stage because the stage specified in always_run_depends_on '{always_run_depends_on}' was never executed.")
            continue

        try:

            color_name = stage.get("color", "").lower()
            colors = {
                "black": "30", "red": "31", "green": "32", "yellow": "33",
                "blue": "34", "magenta": "35", "cyan": "36", "white": "37"
            }

            if action == "print":
                message = stage.get("message", "")
                c_code = colors.get(color_name, "36") # default cyan for print
                logger.info(f"[Stage {idx}] \033[1;{c_code}mPRINT: {message}\033[0m")
                print_tilt_link_if_needed(stage, logger)

            elif action == "wait":
                delay = stage.get("delay_seconds", 0)
                reason = stage.get("reason", "")
                c_code = colors.get(color_name, "36") # default cyan
                if reason:
                    logger.info(f"[Stage {idx}] \033[1;{c_code}mWAIT: Waiting for {delay} seconds (Reason: {reason})...\033[0m")
                else:
                    logger.info(f"[Stage {idx}] \033[1;{c_code}mWAIT: Waiting for {delay} seconds...\033[0m")
                print_tilt_link_if_needed(stage, logger)
                time.sleep(delay)

            elif action == "pause":
                message = stage.get("message", "Scenario paused. Press Enter to continue...")
                c_code = colors.get(color_name, "33") # default yellow for pause
                logger.info(f"[Stage {idx}] \033[1;{c_code}mPAUSE: {message}\033[0m")
                print_tilt_link_if_needed(stage, logger)
                input()

            elif action == "inject_fault":
                mode = stage.get("mode")
                target_ref_id = stage.get("target_ref_id")

                corr_prefix = stage.get("correlation_id_prefix")
                corr_id = f"{corr_prefix}-{int(time.time())}" if corr_prefix else None

                targets = []
                if target_ref_id:
                    if target_ref_id not in stage_groups:
                        raise ValueError(f"Invalid target_ref_id '{target_ref_id}' - not found in previous stages.")
                    targets = stage_groups[target_ref_id]
                    logger.info(f"[Stage {idx}] Targeting exactly {len(targets)} agents from previous stage '{target_ref_id}' for fault '{mode}'.")
                else:
                    target_count = stage.get("target_count", 1)
                    targets = random.sample(list(agent_workers.keys()), min(target_count, len(agent_workers)))
                    logger.info(f"[Stage {idx}] Targeting {len(targets)} random agents for fault '{mode}'.")

                stage_groups[stage_id] = targets
                if corr_id:
                    stage_correlation_ids[stage_id] = corr_id

                for pod in targets:
                    inject_fault(pod, mode, correlation_id=corr_id)
                # injected, so its cleanup stages must run even if the wait below fails
                executed_stages.add(stage_id)

                wait_ms = stage.get("wait_for_fsm_creation_timeout_ms")
                if wait_ms:
                    error_type = stage.get("error_type", mode)
                    logger.info(f"[Stage {idx}] Waiting for FSM to be started/initialized (timeout: {wait_ms}ms)...")
                    for pod in targets:
                        wait_for_fsm_creation(agent_workers[pod], error_type, corr_id, wait_ms)
                    logger.info(f"[Stage {idx}] Verified FSM creation for {len(targets)} targets.")

                if corr_id:
                    logger.info(f"Hint: \033[1;36mView trace at {TILT_URL}/r/(all)/overview?term={corr_id}\033[0m")

            elif action == "kafka_produce_message":
                topic = stage.get("topic")
                payload = stage.get("payload", {})

                target_ref_id = stage.get("target_ref_id")
                if not target_ref_id or target_ref_id not in stage_correlation_ids:
                    raise ValueError(f"[Stage {idx}] 'target_ref_id' must name an earlier inject_fault stage that set correlation_id_prefix")
                corr_id = stage_correlation_ids[target_ref_id]
                targets = stage_groups[target_ref_id]

                # Dynamically fetch the incident_id from Etcd if the scenario needs it to forge a valid payload
                if stage.get("inject_incident_id", False):
                    # We just take the first pod from the target group
                    worker_id = agent_workers[targets[0]]
                    error_type = stage.get("error_type", "latency_spike")
                    wait_ms = stage.get("wait_for_fsm_creation_timeout_ms", 0)
                    payload["incident_id"] = wait_for_fsm_creation(worker_id, error_type, corr_id, wait_ms)
                    logger.info(f"[Stage {idx}] Dynamically injected incident_id '{payload['incident_id']}' into payload.")

                logger.info(f"[Stage {idx}] Producing raw forged message to topic {topic} for correlation_id {corr_id}")
                asyncio.run(kafka_produce_message(topic, corr_id, payload))

            elif action == "wait_for_fsm_state":
                error_type = stage.get("error_type", "latency_spike")
                expected_state = stage.get("expected_state")
                timeout_ms = stage.get("timeout_ms", 30000)

                ref_id = stage.get("target_ref_id")
                if not ref_id:
                    raise ValueError(f"[Stage {idx}] 'target_ref_id' is required for action 'wait_for_fsm_state'")
                if ref_id not in stage_groups:
                    raise ValueError(f"[Stage {idx}] Invalid target_ref_id '{ref_id}' - not found in previous stages")

                targets = stage_groups[ref_id]

                timeout_str = f"{timeout_ms / 60000.0:g} minutes" if timeout_ms >= 60000 else f"{timeout_ms / 1000.0:g} seconds"
                logger.info(f"[Stage {idx}] Waiting up to {timeout_str} for {len(targets)} targets to reach state '{expected_state}'...")

                for pod in targets:
                    wait_for_fsm(agent_workers[pod], error_type, timeout_ms, f"state '{expected_state}'",
                                 lambda s, want=expected_state: s.get("current_state") == want)

                logger.info(f"[Stage {idx}] Successfully verified all targets reached state '{expected_state}'.")

            elif action == "aegis-cli":
                error_type = stage.get("error_type", "latency_spike")
                cli_args = stage.get("args", [])

                target_ref_id = stage.get("target_ref_id")
                if not target_ref_id:
                    raise ValueError(f"[Stage {idx}] 'target_ref_id' is required for action 'aegis-cli' to know which pods to resolve.")
                if target_ref_id not in stage_groups:
                    raise ValueError(f"[Stage {idx}] Invalid target_ref_id '{target_ref_id}' - not found in previous stages.")
                targets = stage_groups[target_ref_id]

                logger.info(f"[Stage {idx}] Running SRE CLI 'resolve' against {len(targets)} agents with args {cli_args}...")

                run_cmd(["mise", "exec", "--", "make", "cli-build"], check=True)

                for pod in targets:
                    worker_id = agent_workers[pod]
                    cmd = ["./bin/aegis", "resolve"] + cli_args + ["--usecase", "scenario", "--non-interactive", worker_id, error_type]
                    if verbose:
                        cmd.append("--verbose")
                    run_cmd(cmd, check=True)
                    logger.info(f"Successfully executed CLI resolve for {worker_id} (Error: {error_type})")

            elif action == "kubectl_scale":
                deployment = stage.get("deployment")
                replicas = stage.get("replicas")
                logger.info(f"[Stage {idx}] Scaling deployment {deployment} to {replicas} replicas...")
                kubectl("scale", "deployment", deployment, f"--replicas={replicas}")

            else:
                raise ValueError(f"Unknown action: {action}")

            executed_stages.add(stage_id)

        except Exception as e:
            logger.error(f"[Stage {idx}] Unexpected exception during {action}: {e}", exc_info=True)
            if not continue_on_err:
                logger.error(f"[Stage {idx}] Exception occurred and continue_on_err=False. Aborting.")
                aborting = True
                continue
            logger.warning(f"[Stage {idx}] Exception occurred but continue_on_err=True. Continuing.")

    if aborting:
        raise RuntimeError("Scenario execution aborted due to errors.")

    logger.info("Scenario execution complete.")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        sys.exit(1)
