#!/usr/bin/env python3
import os
import subprocess
import sys
import time

# ensure_infra lives in scripts/, which isn't a package
script_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.abspath(os.path.join(script_dir, "..", "..", ".."))
sys.path.insert(0, os.path.join(project_root, "scripts"))
from ensure_infra import wait_for_infra  # noqa: E402


def check_ready():
    # short timeout, main() already retries 300 times
    return wait_for_infra("intg-test", timeout_seconds=2)





def main():
    print("\033[36mBootstrapping testing workflow...\033[0m", flush=True)
    
    env = os.environ.copy()
    env["AEGIS_KUBE_CONTEXT"] = "kind-aegis-intg-test"
    
    if check_ready():
        print("\033[36mInfrastructure already running.\033[0m", flush=True)
        try:
            return 0
        except Exception as e:
            print(f"\033[31mError ensuring Kafka topics on existing infra: {e}\033[0m", flush=True)
            print(
                "\033[31mClearing test infrastructure so it restarts on the next run...\033[0m",
                flush=True,
            )
            subprocess.run(["make", "clear-tilt-ports"], env=env, check=False)

            # a corrupted k8s resource can hang tilt api calls in wait_for_infra, so start clean
            print(
                "\033[31mNuking the K8s aegis-system namespace to clear potentially "
                "corrupted state...\033[0m",
                flush=True,
            )
            subprocess.run(
                [
                    "mise",
                    "exec",
                    "--",
                    "kubectl",
                    "--context",
                    "kind-aegis-intg-test",
                    "delete",
                    "namespace",
                    "aegis-system",
                    "--force",
                    "--grace-period=0",
                ],
                check=False,
            )
            raise

    subprocess.run(["make", "clear-tilt-ports"], env=env, check=True)

    print("\033[36mChecking if test cluster exists...\033[0m", flush=True)
    cluster_check = subprocess.run(["kind", "get", "clusters"], capture_output=True, text=True)
    if "aegis-intg-test" not in cluster_check.stdout:
        print("\033[36mTest cluster not found. Creating via make test-tf-up...\033[0m", flush=True)
        subprocess.run(["make", "test-tf-up"], check=True)

    tilt_log_path = os.environ.get("TILT_TEST_LOG", "/tmp/aegis_tilt_test.log")

    print(
        "\033[36mStarting infrastructure via tilt up --port 10352 "
        f"(logging to {tilt_log_path})...\033[0m",
        flush=True,
    )
    env_tilt = os.environ.copy()
    env_tilt["AEGIS_ENV"] = "intg-test"

    # tilt directly, not `make tilt-test-infra-up`:
    # - terminate() on make would orphan the tilt daemon
    # - that target clears ports first, so every run would restart the infra
    # - --stream=true: no tty once detached, the HUD would crash. the make target keeps the HUD
    # the child keeps its own copy of the log fd, so closing ours is fine
    with open(tilt_log_path, "w") as tilt_log:
        tilt_proc = subprocess.Popen(
            [
                "mise",
                "exec",
                "--",
                "tilt",
                "up",
                "--port",
                "10352",
                "--context",
                "kind-aegis-intg-test",
                "-f",
                "Tiltfile.infra",
                "--stream=true",
            ],
            env=env_tilt,
            stdout=tilt_log,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            start_new_session=True,  # outlives this script
        )

    try:
        print("\033[36mWaiting for infrastructure to be ready...\033[0m", flush=True)
        print(
            "Note: This can take a few minutes if Tilt is building images from scratch. "
            "Please be patient!",
            flush=True,
        )
        print(
            "      You can monitor the build progress at \033[1;36mhttp://localhost:10352\033[0m",
            flush=True,
        )
        print(
            "      You can monitor the pods by running \033[1;36mkubectl get pods "
            "-n aegis-system --context=kind-aegis-intg-test\033[0m",
            flush=True,
        )
        ready = False
        for _ in range(300):
            if check_ready():
                ready = True
                break
            time.sleep(1)

        if not ready:
            print(
                "\033[31mInfrastructure failed to become ready after 300 seconds.\033[0m",
                flush=True,
            )
            raise Exception("Infrastructure timeout")
            


        print("\033[36mWaiting for pods to reach Ready state...\033[0m", flush=True)
        subprocess.run(
            [
                "mise",
                "exec",
                "--",
                "kubectl",
                "--context",
                "kind-aegis-intg-test",
                "wait",
                "--for=condition=ready",
                "pod",
                "--all",
                "-n",
                "aegis-system",
                "--timeout=300s",
            ],
            check=True,
        )

        print("\033[36mInfrastructure is ready!\033[0m", flush=True)
        return 0

    except Exception as e:
        print(f"\033[31mError during infrastructure setup: {e}\033[0m", flush=True)
        print("\033[31mClearing test infrastructure...\033[0m", flush=True)
        tilt_proc.terminate()
        subprocess.run(["make", "clear-tilt-ports"], env=env, check=False)

        # a corrupted k8s resource can hang tilt api calls in wait_for_infra, so start clean
        print(
            "\033[31mNuking the K8s aegis-system namespace to clear potentially "
            "corrupted state...\033[0m",
            flush=True,
        )
        subprocess.run(
            [
                "mise",
                "exec",
                "--",
                "kubectl",
                "--context",
                "kind-aegis-intg-test",
                "delete",
                "namespace",
                "aegis-system",
                "--force",
                "--grace-period=0",
            ],
            check=False,
        )
        raise

if __name__ == "__main__":
    sys.exit(main())
