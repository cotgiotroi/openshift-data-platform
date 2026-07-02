"""
End-to-end test: seeds a file in dp-raw/, triggers the Airflow DAG,
waits for completion, verifies output in dp-curated/.
Requires: ECS creds in env, oc CLI configured, Airflow API accessible.
"""
import os
import time
import boto3
import requests
import pytest
from botocore.config import Config

AIRFLOW_URL = os.environ["AIRFLOW_URL"]  # e.g. https://airflow-webserver-dp-airflow.apps.cluster.internal
AIRFLOW_USER = os.environ.get("AIRFLOW_USER", "admin")
AIRFLOW_PASS = os.environ["AIRFLOW_PASS"]
ECS_ENDPOINT = os.environ["ECS_ENDPOINT"]
ECS_ACCESS_KEY = os.environ["ECS_ACCESS_KEY"]
ECS_SECRET_KEY = os.environ["ECS_SECRET_KEY"]
ECS_CA_CERT = os.environ.get("ECS_CA_CERT_PATH", False)

TEST_DATE = "2026-01-01"
TEST_KEY = f"events/{TEST_DATE}/test-event.json"


@pytest.fixture(scope="module")
def s3():
    session = boto3.session.Session()
    return session.client(
        "s3",
        endpoint_url=ECS_ENDPOINT,
        aws_access_key_id=ECS_ACCESS_KEY,
        aws_secret_access_key=ECS_SECRET_KEY,
        verify=ECS_CA_CERT if ECS_CA_CERT else False,
        config=Config(signature_version="s3v4"),
    )


def airflow_request(method: str, path: str, **kwargs):
    return requests.request(
        method,
        f"{AIRFLOW_URL}/api/v1{path}",
        auth=(AIRFLOW_USER, AIRFLOW_PASS),
        verify=False,
        **kwargs,
    )


def test_e2e_spark_pipeline(s3):
    # 1. Seed test data in dp-raw
    payload = b'{"event_id": "e2e-test-001", "type": "click", "ts": "2026-01-01T00:00:00Z"}'
    s3.put_object(Bucket="dp-raw", Key=TEST_KEY, Body=payload)

    # 2. Trigger Airflow DAG
    run_id = f"e2e-test-{int(time.time())}"
    resp = airflow_request("POST", "/dags/spark_batch_pipeline/dagRuns", json={
        "dag_run_id": run_id,
        "conf": {"ds": TEST_DATE},
    })
    assert resp.status_code == 200, f"Failed to trigger DAG: {resp.text}"

    # 3. Wait for DAG run to complete (up to 20 minutes)
    deadline = time.time() + 1200
    state = ""
    while time.time() < deadline:
        r = airflow_request("GET", f"/dags/spark_batch_pipeline/dagRuns/{run_id}")
        state = r.json().get("state", "")
        if state in ("success", "failed"):
            break
        time.sleep(30)

    assert state == "success", f"DAG run ended with state: {state}"

    # 4. Verify output exists in dp-curated
    result = s3.list_objects_v2(Bucket="dp-curated", Prefix=f"events/{TEST_DATE}/")
    assert result.get("KeyCount", 0) > 0, "No output found in dp-curated — Spark job did not write results"

    # 5. Cleanup seed data
    s3.delete_object(Bucket="dp-raw", Key=TEST_KEY)
