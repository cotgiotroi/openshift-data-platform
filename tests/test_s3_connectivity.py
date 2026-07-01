"""
Validates Dell ECS S3 connectivity and bucket structure.
Requires env vars:
  ECS_ENDPOINT  - e.g. https://ecs.internal.company.com:9021
  ECS_ACCESS_KEY
  ECS_SECRET_KEY
  ECS_CA_CERT_PATH - path to CA cert PEM file (or set to empty to skip SSL verify)
"""
import os
import pytest
import boto3
from botocore.config import Config

REQUIRED_BUCKETS = ["dp-raw", "dp-staging", "dp-curated", "dp-airflow"]

@pytest.fixture(scope="module")
def s3_client():
    endpoint = os.environ["ECS_ENDPOINT"]
    access_key = os.environ["ECS_ACCESS_KEY"]
    secret_key = os.environ["ECS_SECRET_KEY"]
    ca_cert = os.environ.get("ECS_CA_CERT_PATH", False)

    session = boto3.session.Session()
    client = session.client(
        service_name="s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        verify=ca_cert if ca_cert else False,
        config=Config(signature_version="s3v4"),
    )
    return client


def test_s3_list_buckets(s3_client):
    response = s3_client.list_buckets()
    assert response["ResponseMetadata"]["HTTPStatusCode"] == 200


def test_required_buckets_exist(s3_client):
    response = s3_client.list_buckets()
    existing = {b["Name"] for b in response.get("Buckets", [])}
    for bucket in REQUIRED_BUCKETS:
        assert bucket in existing, f"Bucket '{bucket}' not found in ECS. Create it first."


def test_s3_write_read_delete(s3_client):
    test_key = "dp-platform-connectivity-test/probe.txt"
    s3_client.put_object(Bucket="dp-staging", Key=test_key, Body=b"connectivity-ok")
    obj = s3_client.get_object(Bucket="dp-staging", Key=test_key)
    assert obj["Body"].read() == b"connectivity-ok"
    s3_client.delete_object(Bucket="dp-staging", Key=test_key)
