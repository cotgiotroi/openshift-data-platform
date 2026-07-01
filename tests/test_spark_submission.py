"""
Submits a test SparkApplication CRD and waits for COMPLETED state.
Requires: kubectl/oc configured, dp-spark namespace ready.
"""
import subprocess
import time
import pytest
import json

NAMESPACE = "dp-spark"
APP_NAME = "dp-test-pi"
TIMEOUT_SEC = 300


def kubectl_get_spark_state(app_name: str, namespace: str) -> str:
    result = subprocess.run(
        ["oc", "get", "sparkapplication", app_name, "-n", namespace,
         "-o", "jsonpath={.status.applicationState.state}"],
        capture_output=True, text=True
    )
    return result.stdout.strip()


def test_spark_operator_crd_exists():
    result = subprocess.run(
        ["oc", "get", "crd", "sparkapplications.sparkoperator.k8s.io"],
        capture_output=True, text=True
    )
    assert result.returncode == 0, "SparkApplication CRD not found — install spark-operator first"


def test_spark_pi_job_completes():
    # Apply test SparkApplication
    result = subprocess.run(
        ["oc", "apply", "-f", "spark/sample-spark-app.yaml", "-n", NAMESPACE],
        capture_output=True, text=True
    )
    assert result.returncode == 0, f"Failed to apply: {result.stderr}"

    # Wait for COMPLETED or FAILED
    deadline = time.time() + TIMEOUT_SEC
    state = ""
    while time.time() < deadline:
        state = kubectl_get_spark_state(APP_NAME, NAMESPACE)
        if state in ("COMPLETED", "FAILED", "SUBMISSION_FAILED"):
            break
        time.sleep(10)

    # Cleanup
    subprocess.run(["oc", "delete", "sparkapplication", APP_NAME, "-n", NAMESPACE],
                   capture_output=True)
    assert state == "COMPLETED", f"Spark job ended with state: {state}"
