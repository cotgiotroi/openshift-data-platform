"""
Submits a test FlinkDeployment and waits for RUNNING state.
Requires: oc configured, dp-flink namespace ready.
"""
import subprocess
import time
import pytest

NAMESPACE = "dp-flink"
DEPLOYMENT_NAME = "dp-test-flink"
TIMEOUT_SEC = 300


def get_flink_state(name: str, namespace: str) -> str:
    result = subprocess.run(
        ["oc", "get", "flinkdeployment", name, "-n", namespace,
         "-o", "jsonpath={.status.lifecycleState}"],
        capture_output=True, text=True
    )
    return result.stdout.strip()


def test_flink_operator_crd_exists():
    result = subprocess.run(
        ["oc", "get", "crd", "flinkdeployments.flink.apache.org"],
        capture_output=True, text=True
    )
    assert result.returncode == 0, "FlinkDeployment CRD not found — install flink-operator first"


def test_flink_session_cluster_running():
    result = subprocess.run(
        ["oc", "apply", "-f", "flink/sample-flink-job.yaml", "-n", NAMESPACE],
        capture_output=True, text=True
    )
    assert result.returncode == 0, f"Failed to apply: {result.stderr}"

    deadline = time.time() + TIMEOUT_SEC
    state = ""
    while time.time() < deadline:
        state = get_flink_state(DEPLOYMENT_NAME, NAMESPACE)
        if state in ("STABLE", "FAILED"):
            break
        time.sleep(10)

    subprocess.run(["oc", "delete", "flinkdeployment", DEPLOYMENT_NAME, "-n", NAMESPACE],
                   capture_output=True)
    assert state == "STABLE", f"Flink deployment lifecycle state: {state}"
