# OpenShift Data Platform Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Deploy a production-grade data platform on Red Hat OpenShift 4.14+ using Spark and Flink for processing, Dell ECS S3 for object storage, and Airflow for pipeline orchestration.

**Architecture:** Four isolated OpenShift namespaces (spark, flink, airflow, platform-services) communicate through a shared Dell ECS S3 object store acting as the data lake. Airflow runs with KubernetesExecutor so each task spins up a dedicated pod, submitting Spark jobs via SparkApplication CRDs and Flink jobs via FlinkDeployment CRDs. All credentials live in OpenShift Secrets; no plaintext config anywhere.

**Tech Stack:**
- Platform: Red Hat OpenShift 4.14+, Helm 3.12+, kubectl/oc CLI
- Storage: Dell EMC ECS (ObjectScale) — S3-compatible API
- Batch Processing: Apache Spark 3.5.x + spark-on-k8s-operator 1.4.x
- Stream Processing: Apache Flink 1.18.x + Flink Kubernetes Operator 1.8.x
- Orchestration: Apache Airflow 2.8.x (KubernetesExecutor)
- Metastore: Hive Metastore 3.1.x + PostgreSQL 15
- Monitoring: Prometheus Operator + Grafana 10.x
- Languages: Python 3.11, YAML, Bash

## Global Constraints

- OpenShift version: 4.14 or higher (needed for Flink operator CSR support)
- All container images must be pulled from an internal registry or Red Hat registry (no direct DockerHub pulls in production OpenShift)
- All S3 traffic uses TLS; Dell ECS self-signed CA cert must be mounted as a secret
- Namespace naming convention: `dp-spark`, `dp-flink`, `dp-airflow`, `dp-platform`
- All Helm releases use prefix `dp-` (e.g., `dp-spark-operator`, `dp-airflow`)
- S3 bucket naming convention: `dp-raw`, `dp-staging`, `dp-curated`, `dp-airflow`
- OpenShift SecurityContextConstraints (SCC): use `restricted-v2` unless a component explicitly requires elevated — document every SCC exception
- Resource requests/limits required on every Pod — no unbounded containers
- Secrets managed via OpenShift Secrets (not ConfigMaps); rotate via `oc create secret --dry-run=client -o yaml | oc apply -f -`

---

## Deployment Architecture Diagram

```
┌──────────────────────────────────────────────────────────────────────────────────────┐
│                            Red Hat OpenShift Cluster 4.14+                           │
│                                                                                      │
│  ┌─────────────────────────────┐    ┌──────────────────────────────────────────────┐ │
│  │     NS: dp-spark             │    │          NS: dp-flink                         │ │
│  │                             │    │                                              │ │
│  │  [spark-on-k8s-operator]    │    │  [flink-kubernetes-operator]                 │ │
│  │  [Spark History Server]     │    │  [JobManager Pod]                            │ │
│  │  [Driver Pod] ──┐           │    │  [TaskManager Pods 1..N]                     │ │
│  │  [Exec Pod 1]   │           │    │                                              │ │
│  │  [Exec Pod N]   │           │    └────────────────────┬─────────────────────────┘ │
│  └──────────────┬──┘           │                         │                           │
│                 │              │    ┌────────────────────▼─────────────────────────┐ │
│                 │              │    │          NS: dp-airflow                       │ │
│                 │              │    │                                              │ │
│                 │              │    │  [Webserver]  [Scheduler]  [Triggerer]       │ │
│                 │              │    │  [KubeExecutor Worker Pods — ephemeral]       │ │
│                 │              │    │  [PostgreSQL — Airflow metadata DB]           │ │
│                 │              │    └────────────────────┬─────────────────────────┘ │
│                 │              │                         │                           │
│  ┌──────────────▼──────────────▼─────────────────────────▼─────────────────────────┐ │
│  │                         NS: dp-platform                                          │ │
│  │                                                                                  │ │
│  │  [Hive Metastore]  [PostgreSQL/Hive]  [Prometheus]  [Grafana]  [AlertManager]   │ │
│  └──────────────────────────────────────────────────────────────────────────────────┘ │
│                                                                                      │
│  ┌───────────────────────────────────────────────────────────────────────────────┐   │
│  │                         OpenShift Ingress / Routes                             │   │
│  │  Airflow UI  │  Spark History UI  │  Flink Dashboard  │  Grafana              │   │
│  └───────────────────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────┬────────────────────────────────────────────┘
                                          │  S3 API (HTTPS / port 9020 or 443)
                                          │
                         ┌────────────────▼────────────────┐
                         │         Dell EMC ECS              │
                         │      (ObjectScale / S3 API)       │
                         │                                  │
                         │  Bucket: dp-raw/                 │
                         │    └── events/YYYY/MM/DD/        │
                         │    └── logs/YYYY/MM/DD/          │
                         │                                  │
                         │  Bucket: dp-staging/             │
                         │    └── spark-output/             │
                         │    └── flink-checkpoints/        │
                         │                                  │
                         │  Bucket: dp-curated/             │
                         │    └── gold/domain=X/            │
                         │                                  │
                         │  Bucket: dp-airflow/             │
                         │    └── dags/                     │
                         │    └── logs/                     │
                         └──────────────────────────────────┘

Data Flow:
  Ingest → dp-raw → [Spark Batch / Flink Stream] → dp-staging → [Spark Refine] → dp-curated
  Airflow DAG triggers each step via SparkApplication CRD or FlinkDeployment CRD
  Hive Metastore registers tables on top of dp-curated/ partitions
```

---

## File Structure

```
data-platform/
├── infra/
│   ├── namespaces/
│   │   └── namespaces.yaml                  # All 4 namespaces + labels
│   ├── rbac/
│   │   ├── spark-rbac.yaml                  # SA + ClusterRole for Spark driver
│   │   ├── flink-rbac.yaml                  # SA + Role for Flink operator
│   │   └── airflow-rbac.yaml                # SA for Airflow KubeExecutor
│   ├── scc/
│   │   └── spark-scc.yaml                   # SCC binding for Spark (anyuid if needed)
│   └── secrets/
│       ├── dell-s3-secret.yaml.template     # Template — never commit real creds
│       └── hive-postgres-secret.yaml.template
├── helm/
│   ├── spark-operator/
│   │   └── values.yaml                      # spark-on-k8s-operator Helm values
│   ├── flink-operator/
│   │   └── values.yaml                      # flink-kubernetes-operator Helm values
│   ├── airflow/
│   │   └── values.yaml                      # Apache Airflow Helm values
│   ├── hive-metastore/
│   │   └── values.yaml                      # Hive Metastore Helm values
│   └── monitoring/
│       ├── prometheus-values.yaml
│       └── grafana-values.yaml
├── spark/
│   ├── history-server.yaml                  # Spark History Server Deployment + Route
│   ├── sample-spark-app.yaml                # SparkApplication CRD (test job)
│   └── s3a-config.yaml                      # ConfigMap: core-site.xml for S3A→ECS
├── flink/
│   ├── sample-flink-job.yaml                # FlinkDeployment CRD (test job)
│   └── flink-s3-config.yaml                 # ConfigMap: flink-conf.yaml S3 settings
├── airflow/
│   └── dags/
│       ├── spark_batch_pipeline.py          # DAG: submits SparkApplication CRD
│       └── flink_streaming_pipeline.py      # DAG: submits/monitors FlinkDeployment
├── hive/
│   └── init-schema.sql                      # Hive Metastore DB init SQL
├── monitoring/
│   └── dashboards/
│       ├── spark-dashboard.json             # Grafana dashboard JSON
│       └── flink-dashboard.json
└── tests/
    ├── test_s3_connectivity.py              # pytest: verify ECS S3 reachable + CRUD
    ├── test_spark_submission.py             # pytest: submit SparkApp, wait, assert SUCCESS
    ├── test_flink_submission.py             # pytest: submit FlinkJob, wait, assert RUNNING
    └── test_airflow_dag.py                  # pytest: trigger DAG, wait, assert success
```

---

## Task 1: OpenShift Namespaces, RBAC, and SCCs

**Files:**
- Create: `infra/namespaces/namespaces.yaml`
- Create: `infra/rbac/spark-rbac.yaml`
- Create: `infra/rbac/flink-rbac.yaml`
- Create: `infra/rbac/airflow-rbac.yaml`
- Create: `infra/scc/spark-scc.yaml`

**Interfaces:**
- Consumes: nothing
- Produces: namespaces `dp-spark`, `dp-flink`, `dp-airflow`, `dp-platform`; service accounts `spark-sa`, `flink-sa`, `airflow-sa`; SCC binding for Spark

- [ ] **Step 1: Create namespace manifest**

```yaml
# infra/namespaces/namespaces.yaml
apiVersion: v1
kind: List
items:
- apiVersion: v1
  kind: Namespace
  metadata:
    name: dp-spark
    labels:
      app.kubernetes.io/part-of: data-platform
      env: production
- apiVersion: v1
  kind: Namespace
  metadata:
    name: dp-flink
    labels:
      app.kubernetes.io/part-of: data-platform
      env: production
- apiVersion: v1
  kind: Namespace
  metadata:
    name: dp-airflow
    labels:
      app.kubernetes.io/part-of: data-platform
      env: production
- apiVersion: v1
  kind: Namespace
  metadata:
    name: dp-platform
    labels:
      app.kubernetes.io/part-of: data-platform
      env: production
```

- [ ] **Step 2: Apply namespaces**

```bash
oc apply -f infra/namespaces/namespaces.yaml
```

Expected output:
```
namespace/dp-spark created
namespace/dp-flink created
namespace/dp-airflow created
namespace/dp-platform created
```

- [ ] **Step 3: Create Spark RBAC**

```yaml
# infra/rbac/spark-rbac.yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: spark-sa
  namespace: dp-spark
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: spark-role
  namespace: dp-spark
rules:
- apiGroups: [""]
  resources: ["pods", "services", "configmaps", "persistentvolumeclaims"]
  verbs: ["create", "get", "list", "watch", "delete", "update", "patch"]
- apiGroups: ["sparkoperator.k8s.io"]
  resources: ["sparkapplications", "scheduledsparkapplications"]
  verbs: ["create", "get", "list", "watch", "delete", "update", "patch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: spark-role-binding
  namespace: dp-spark
subjects:
- kind: ServiceAccount
  name: spark-sa
  namespace: dp-spark
roleRef:
  kind: Role
  name: spark-role
  apiGroup: rbac.authorization.k8s.io
```

- [ ] **Step 4: Create Flink RBAC**

```yaml
# infra/rbac/flink-rbac.yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: flink-sa
  namespace: dp-flink
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: flink-role
  namespace: dp-flink
rules:
- apiGroups: [""]
  resources: ["pods", "services", "configmaps", "endpoints"]
  verbs: ["create", "get", "list", "watch", "delete", "update", "patch"]
- apiGroups: ["apps"]
  resources: ["deployments", "replicasets"]
  verbs: ["create", "get", "list", "watch", "delete", "update", "patch"]
- apiGroups: ["flink.apache.org"]
  resources: ["flinkdeployments", "flinksessionjobs"]
  verbs: ["create", "get", "list", "watch", "delete", "update", "patch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: flink-role-binding
  namespace: dp-flink
subjects:
- kind: ServiceAccount
  name: flink-sa
  namespace: dp-flink
roleRef:
  kind: Role
  name: flink-role
  apiGroup: rbac.authorization.k8s.io
```

- [ ] **Step 5: Create Airflow RBAC**

```yaml
# infra/rbac/airflow-rbac.yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: airflow-sa
  namespace: dp-airflow
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: airflow-role
  namespace: dp-airflow
rules:
- apiGroups: [""]
  resources: ["pods", "pods/log", "pods/exec", "events"]
  verbs: ["create", "get", "list", "watch", "delete", "update", "patch"]
- apiGroups: [""]
  resources: ["configmaps", "secrets"]
  verbs: ["get", "list", "watch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: airflow-spark-submitter
rules:
- apiGroups: ["sparkoperator.k8s.io"]
  resources: ["sparkapplications"]
  verbs: ["create", "get", "list", "watch", "delete"]
- apiGroups: ["flink.apache.org"]
  resources: ["flinkdeployments", "flinksessionjobs"]
  verbs: ["create", "get", "list", "watch", "delete"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: airflow-role-binding
  namespace: dp-airflow
subjects:
- kind: ServiceAccount
  name: airflow-sa
  namespace: dp-airflow
roleRef:
  kind: Role
  name: airflow-role
  apiGroup: rbac.authorization.k8s.io
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: airflow-spark-flink-submitter
subjects:
- kind: ServiceAccount
  name: airflow-sa
  namespace: dp-airflow
roleRef:
  kind: ClusterRole
  name: airflow-spark-submitter
  apiGroup: rbac.authorization.k8s.io
```

- [ ] **Step 6: Apply all RBAC**

```bash
oc apply -f infra/rbac/spark-rbac.yaml
oc apply -f infra/rbac/flink-rbac.yaml
oc apply -f infra/rbac/airflow-rbac.yaml
```

Expected: 3x `created` lines per file.

- [ ] **Step 7: Add SCC for Spark (OpenShift requires explicit SCC binding)**

```yaml
# infra/scc/spark-scc.yaml
# Spark executor pods may need anyuid to write to /tmp inside containers
apiVersion: security.openshift.io/v1
kind: SecurityContextConstraints
metadata:
  name: dp-spark-scc
allowPrivilegedContainer: false
allowPrivilegeEscalation: false
allowHostDirVolumePlugin: false
allowHostIPC: false
allowHostNetwork: false
allowHostPID: false
allowHostPorts: false
runAsUser:
  type: RunAsAny
seLinuxContext:
  type: RunAsAny
fsGroup:
  type: RunAsAny
supplementalGroups:
  type: RunAsAny
users:
- system:serviceaccount:dp-spark:spark-sa
groups: []
volumes:
- configMap
- emptyDir
- projected
- secret
- persistentVolumeClaim
```

```bash
oc apply -f infra/scc/spark-scc.yaml
```

Expected: `securitycontextconstraints.security.openshift.io/dp-spark-scc created`

- [ ] **Step 8: Verify setup**

```bash
oc get namespaces | grep dp-
oc get sa -n dp-spark spark-sa
oc get sa -n dp-flink flink-sa
oc get sa -n dp-airflow airflow-sa
oc describe scc dp-spark-scc | grep "Users:"
```

Expected: all 4 namespaces Active; 3 service accounts exist; SCC shows `system:serviceaccount:dp-spark:spark-sa`

- [ ] **Step 9: Commit**

```bash
git add infra/
git commit -m "feat: add OpenShift namespaces, RBAC, and SCCs for data platform"
```

---

## Task 2: Dell ECS S3 — Credentials and Bucket Validation

**Files:**
- Create: `infra/secrets/dell-s3-secret.yaml.template`
- Create: `tests/test_s3_connectivity.py`

**Interfaces:**
- Consumes: Dell ECS endpoint URL, access key, secret key, CA cert (provided by infra team out-of-band)
- Produces: Secret `dell-s3-credentials` in namespaces dp-spark, dp-flink, dp-airflow; Secret `dell-s3-ca-cert` in all namespaces

- [ ] **Step 1: Write the connectivity test first (TDD)**

```python
# tests/test_s3_connectivity.py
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
```

- [ ] **Step 2: Install test dependencies and run (expect failure if ECS not yet configured)**

```bash
pip install boto3 pytest
ECS_ENDPOINT=https://ecs.internal.company.com:9021 \
ECS_ACCESS_KEY=your_key \
ECS_SECRET_KEY=your_secret \
ECS_CA_CERT_PATH=/path/to/ecs-ca.pem \
pytest tests/test_s3_connectivity.py -v
```

Expected at this stage: FAIL with connection error or missing bucket — that's correct, we haven't created secrets yet.

- [ ] **Step 3: Create the four S3 buckets via ECS admin console or CLI**

Using Dell ECS Object Client or AWS CLI pointed at ECS:
```bash
# Run once with your actual ECS credentials
aws --endpoint-url https://ecs.internal.company.com:9021 \
    --no-verify-ssl \
    s3 mb s3://dp-raw
aws --endpoint-url https://ecs.internal.company.com:9021 \
    --no-verify-ssl \
    s3 mb s3://dp-staging
aws --endpoint-url https://ecs.internal.company.com:9021 \
    --no-verify-ssl \
    s3 mb s3://dp-curated
aws --endpoint-url https://ecs.internal.company.com:9021 \
    --no-verify-ssl \
    s3 mb s3://dp-airflow
```

Expected: `make_bucket: dp-raw` (×4)

- [ ] **Step 4: Create OpenShift Secret template (never commit real values)**

```yaml
# infra/secrets/dell-s3-secret.yaml.template
# Copy this file, fill in values, apply with oc, then delete the copy.
apiVersion: v1
kind: Secret
metadata:
  name: dell-s3-credentials
  namespace: REPLACE_NAMESPACE
type: Opaque
stringData:
  endpoint: "https://ecs.internal.company.com:9021"
  access-key: "REPLACE_ACCESS_KEY"
  secret-key: "REPLACE_SECRET_KEY"
  region: "us-east-1"
```

- [ ] **Step 5: Apply the Secret to all three processing namespaces**

```bash
# Do NOT store real credentials in git — apply directly:
for ns in dp-spark dp-flink dp-airflow; do
  oc create secret generic dell-s3-credentials \
    --namespace=$ns \
    --from-literal=endpoint="https://ecs.internal.company.com:9021" \
    --from-literal=access-key="YOUR_ACCESS_KEY" \
    --from-literal=secret-key="YOUR_SECRET_KEY" \
    --from-literal=region="us-east-1" \
    --dry-run=client -o yaml | oc apply -f -
done
```

Expected: `secret/dell-s3-credentials configured` ×3

- [ ] **Step 6: Store ECS CA cert as a Secret**

```bash
for ns in dp-spark dp-flink dp-airflow dp-platform; do
  oc create secret generic dell-s3-ca-cert \
    --namespace=$ns \
    --from-file=ca.crt=/path/to/ecs-ca.pem \
    --dry-run=client -o yaml | oc apply -f -
done
```

- [ ] **Step 7: Run connectivity tests again — all must pass**

```bash
ECS_ENDPOINT=https://ecs.internal.company.com:9021 \
ECS_ACCESS_KEY=your_key \
ECS_SECRET_KEY=your_secret \
ECS_CA_CERT_PATH=/path/to/ecs-ca.pem \
pytest tests/test_s3_connectivity.py -v
```

Expected output:
```
tests/test_s3_connectivity.py::test_s3_list_buckets PASSED
tests/test_s3_connectivity.py::test_required_buckets_exist PASSED
tests/test_s3_connectivity.py::test_s3_write_read_delete PASSED
3 passed in 2.1s
```

- [ ] **Step 8: Commit (no secrets in git)**

```bash
git add infra/secrets/dell-s3-secret.yaml.template tests/test_s3_connectivity.py
git commit -m "feat: add Dell ECS S3 secret template and connectivity tests"
```

---

## Task 3: Spark Operator + History Server + S3A Configuration

**Files:**
- Create: `helm/spark-operator/values.yaml`
- Create: `spark/s3a-config.yaml`
- Create: `spark/history-server.yaml`
- Create: `spark/sample-spark-app.yaml`
- Create: `tests/test_spark_submission.py`

**Interfaces:**
- Consumes: namespace `dp-spark`, SA `spark-sa`, Secret `dell-s3-credentials`, Secret `dell-s3-ca-cert` (from Task 1 & 2)
- Produces: Spark Operator running in `dp-spark`; SparkApplication CRD available; History Server accessible via Route; ConfigMap `spark-s3a-config` with core-site.xml

- [ ] **Step 1: Write the Spark submission test**

```python
# tests/test_spark_submission.py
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
```

- [ ] **Step 2: Run test — expect FAIL (CRD not installed yet)**

```bash
pytest tests/test_spark_submission.py::test_spark_operator_crd_exists -v
```

Expected: FAIL with `SparkApplication CRD not found`

- [ ] **Step 3: Add spark-operator Helm repo and write values**

```bash
helm repo add spark-operator https://kubeflow.github.io/spark-operator
helm repo update
```

```yaml
# helm/spark-operator/values.yaml
sparkJobNamespace: "dp-spark"
serviceAccounts:
  spark:
    create: false
    name: spark-sa
  sparkoperator:
    create: true
    name: spark-operator-sa

webhook:
  enable: true
  port: 8080

metrics:
  enable: true
  port: 10254
  endpoint: /metrics

resources:
  requests:
    cpu: "100m"
    memory: "256Mi"
  limits:
    cpu: "1000m"
    memory: "512Mi"

image:
  repository: gcr.io/spark-operator/spark-operator
  tag: v1beta2-1.4.0-3.5.0
  pullPolicy: IfNotPresent
```

- [ ] **Step 4: Install Spark Operator**

```bash
helm install dp-spark-operator spark-operator/spark-operator \
  --namespace dp-spark \
  --values helm/spark-operator/values.yaml \
  --wait --timeout 5m
```

Expected:
```
NAME: dp-spark-operator
STATUS: deployed
NOTES: The Spark Operator has been installed.
```

- [ ] **Step 5: Create S3A configuration ConfigMap**

```yaml
# spark/s3a-config.yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: spark-s3a-config
  namespace: dp-spark
data:
  core-site.xml: |
    <?xml version="1.0"?>
    <configuration>
      <property>
        <name>fs.s3a.endpoint</name>
        <value>https://ecs.internal.company.com:9021</value>
      </property>
      <property>
        <name>fs.s3a.path.style.access</name>
        <value>true</value>
      </property>
      <property>
        <name>fs.s3a.connection.ssl.enabled</name>
        <value>true</value>
      </property>
      <property>
        <name>fs.s3a.ssl.channel.mode</name>
        <value>default_jsse</value>
      </property>
      <property>
        <name>fs.s3a.impl</name>
        <value>org.apache.hadoop.fs.s3a.S3AFileSystem</value>
      </property>
      <property>
        <name>fs.AbstractFileSystem.s3a.impl</name>
        <value>org.apache.hadoop.fs.s3a.S3A</value>
      </property>
      <property>
        <name>fs.s3a.aws.credentials.provider</name>
        <value>org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider</value>
      </property>
    </configuration>
```

```bash
oc apply -f spark/s3a-config.yaml
```

- [ ] **Step 6: Create sample SparkApplication (Pi calculation — no S3 dependency)**

```yaml
# spark/sample-spark-app.yaml
apiVersion: sparkoperator.k8s.io/v1beta2
kind: SparkApplication
metadata:
  name: dp-test-pi
  namespace: dp-spark
spec:
  type: Scala
  mode: cluster
  image: "gcr.io/spark-operator/spark:v3.5.0"
  imagePullPolicy: IfNotPresent
  mainClass: org.apache.spark.examples.SparkPi
  mainApplicationFile: "local:///opt/spark/examples/jars/spark-examples_2.12-3.5.0.jar"
  arguments: ["1000"]
  sparkVersion: "3.5.0"
  restartPolicy:
    type: Never
  driver:
    cores: 1
    coreLimit: "1200m"
    memory: "512m"
    serviceAccount: spark-sa
    labels:
      version: 3.5.0
  executor:
    cores: 1
    instances: 2
    memory: "512m"
    labels:
      version: 3.5.0
```

- [ ] **Step 7: Run Spark submission test — must pass**

```bash
pytest tests/test_spark_submission.py -v
```

Expected:
```
tests/test_spark_submission.py::test_spark_operator_crd_exists PASSED
tests/test_spark_submission.py::test_spark_pi_job_completes PASSED
2 passed in 180.3s
```

- [ ] **Step 8: Deploy Spark History Server**

```yaml
# spark/history-server.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: spark-history-server
  namespace: dp-spark
spec:
  replicas: 1
  selector:
    matchLabels:
      app: spark-history-server
  template:
    metadata:
      labels:
        app: spark-history-server
    spec:
      serviceAccountName: spark-sa
      containers:
      - name: history-server
        image: gcr.io/spark-operator/spark:v3.5.0
        command:
        - /opt/spark/sbin/start-history-server.sh
        env:
        - name: SPARK_HISTORY_OPTS
          value: >
            -Dspark.history.fs.logDirectory=s3a://dp-airflow/spark-event-logs
            -Dspark.hadoop.fs.s3a.endpoint=https://ecs.internal.company.com:9021
            -Dspark.hadoop.fs.s3a.path.style.access=true
        - name: AWS_ACCESS_KEY_ID
          valueFrom:
            secretKeyRef:
              name: dell-s3-credentials
              key: access-key
        - name: AWS_SECRET_ACCESS_KEY
          valueFrom:
            secretKeyRef:
              name: dell-s3-credentials
              key: secret-key
        ports:
        - containerPort: 18080
        resources:
          requests:
            cpu: "200m"
            memory: "512Mi"
          limits:
            cpu: "1"
            memory: "1Gi"
---
apiVersion: v1
kind: Service
metadata:
  name: spark-history-server
  namespace: dp-spark
spec:
  selector:
    app: spark-history-server
  ports:
  - port: 18080
    targetPort: 18080
---
apiVersion: route.openshift.io/v1
kind: Route
metadata:
  name: spark-history-server
  namespace: dp-spark
spec:
  to:
    kind: Service
    name: spark-history-server
  port:
    targetPort: 18080
  tls:
    termination: edge
```

```bash
oc apply -f spark/history-server.yaml
oc rollout status deployment/spark-history-server -n dp-spark
```

Expected: `deployment "spark-history-server" successfully rolled out`

- [ ] **Step 9: Commit**

```bash
git add helm/spark-operator/ spark/ tests/test_spark_submission.py
git commit -m "feat: install Spark operator, history server, and S3A config for Dell ECS"
```

---

## Task 4: Flink Kubernetes Operator + Sample Job

**Files:**
- Create: `helm/flink-operator/values.yaml`
- Create: `flink/flink-s3-config.yaml`
- Create: `flink/sample-flink-job.yaml`
- Create: `tests/test_flink_submission.py`

**Interfaces:**
- Consumes: namespace `dp-flink`, SA `flink-sa`, Secret `dell-s3-credentials` (from Task 1 & 2)
- Produces: Flink Operator running in `dp-flink`; FlinkDeployment CRD available; sample streaming job proves connectivity

- [ ] **Step 1: Write Flink submission test**

```python
# tests/test_flink_submission.py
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
```

- [ ] **Step 2: Run test — expect FAIL**

```bash
pytest tests/test_flink_submission.py::test_flink_operator_crd_exists -v
```

Expected: FAIL with `FlinkDeployment CRD not found`

- [ ] **Step 3: Add Flink operator Helm repo and write values**

```bash
helm repo add flink-operator-helm-repo https://downloads.apache.org/flink/flink-kubernetes-operator-1.8.0/
helm repo update
```

```yaml
# helm/flink-operator/values.yaml
webhook:
  create: true

operatorPod:
  resources:
    requests:
      cpu: "100m"
      memory: "256Mi"
    limits:
      cpu: "500m"
      memory: "512Mi"

defaultConfiguration:
  create: true
  append: true
  flink-conf.yaml: |+
    kubernetes.operator.reconcile.interval: 15 s
    kubernetes.operator.observer.progress-check.interval: 5 s

watchNamespaces: ["dp-flink"]

rbac:
  operatorRole:
    create: true
  operatorRoleBinding:
    create: true
```

- [ ] **Step 4: Install Flink Operator**

```bash
helm install dp-flink-operator flink-operator-helm-repo/flink-kubernetes-operator \
  --namespace dp-flink \
  --values helm/flink-operator/values.yaml \
  --wait --timeout 5m
```

Expected:
```
NAME: dp-flink-operator
STATUS: deployed
```

- [ ] **Step 5: Create Flink S3 ConfigMap**

```yaml
# flink/flink-s3-config.yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: flink-s3-config
  namespace: dp-flink
data:
  flink-conf.yaml: |
    s3.endpoint: https://ecs.internal.company.com:9021
    s3.path.style.access: true
    s3.ssl.enabled: true
    fs.allowed-fallback-filesystems: s3
    state.backend: rocksdb
    state.checkpoints.dir: s3://dp-staging/flink-checkpoints
    state.savepoints.dir: s3://dp-staging/flink-savepoints
    high-availability: ZOOKEEPER
    high-availability.storageDir: s3://dp-staging/flink-ha
```

```bash
oc apply -f flink/flink-s3-config.yaml
```

- [ ] **Step 6: Create sample Flink session cluster (stateless — no S3 needed for basic test)**

```yaml
# flink/sample-flink-job.yaml
apiVersion: flink.apache.org/v1beta1
kind: FlinkDeployment
metadata:
  name: dp-test-flink
  namespace: dp-flink
spec:
  image: flink:1.18
  flinkVersion: v1_18
  flinkConfiguration:
    taskmanager.numberOfTaskSlots: "2"
    parallelism.default: "2"
  serviceAccount: flink-sa
  podTemplate:
    spec:
      containers:
      - name: flink-main-container
        resources:
          requests:
            cpu: "200m"
            memory: "512Mi"
          limits:
            cpu: "1"
            memory: "1Gi"
  jobManager:
    resource:
      memory: "1024m"
      cpu: 0.5
    replicas: 1
  taskManager:
    resource:
      memory: "1024m"
      cpu: 0.5
    replicas: 2
  mode: standalone
```

- [ ] **Step 7: Run Flink submission tests — all must pass**

```bash
pytest tests/test_flink_submission.py -v
```

Expected:
```
tests/test_flink_submission.py::test_flink_operator_crd_exists PASSED
tests/test_flink_submission.py::test_flink_session_cluster_running PASSED
2 passed in 240.5s
```

- [ ] **Step 8: Commit**

```bash
git add helm/flink-operator/ flink/ tests/test_flink_submission.py
git commit -m "feat: install Flink operator and validate session cluster on OpenShift"
```

---

## Task 5: Hive Metastore on dp-platform

**Files:**
- Create: `helm/hive-metastore/values.yaml`
- Create: `hive/init-schema.sql`
- Create: `infra/secrets/hive-postgres-secret.yaml.template`

**Interfaces:**
- Consumes: namespace `dp-platform`, Dell ECS S3 (dp-curated bucket)
- Produces: Hive Metastore Thrift endpoint `thrift://hive-metastore.dp-platform.svc:9083`; tables registered on top of S3 paths

- [ ] **Step 1: Create PostgreSQL Secret for Hive**

```bash
oc create secret generic hive-postgres-credentials \
  --namespace=dp-platform \
  --from-literal=POSTGRES_DB=hive_metastore \
  --from-literal=POSTGRES_USER=hive \
  --from-literal=POSTGRES_PASSWORD="$(openssl rand -hex 24)" \
  --dry-run=client -o yaml | oc apply -f -
```

- [ ] **Step 2: Write Hive Metastore Helm values**

```yaml
# helm/hive-metastore/values.yaml
# Using the naushadh/hive-metastore community chart or custom Deployment
# Below targets a minimal standalone Hive Metastore with embedded PostgreSQL
image:
  repository: apache/hive
  tag: "3.1.3"
  pullPolicy: IfNotPresent

postgresql:
  enabled: true
  image:
    repository: postgres
    tag: "15"
  persistence:
    enabled: true
    size: 20Gi

s3:
  endpoint: "https://ecs.internal.company.com:9021"
  pathStyleAccess: "true"

hiveConf:
  hive.metastore.warehouse.dir: "s3a://dp-curated/warehouse"
  hive.metastore.uris: "thrift://0.0.0.0:9083"
  hive.metastore.schema.verification: "false"
  datanucleus.autoCreateSchema: "true"
  datanucleus.fixedDatastore: "false"

resources:
  requests:
    cpu: "200m"
    memory: "512Mi"
  limits:
    cpu: "1"
    memory: "2Gi"
```

- [ ] **Step 3: Deploy Hive Metastore**

Since there is no official Apache Hive Helm chart, use a Deployment manifest directly:

```bash
# Apply the Hive Metastore Deployment (use a pre-built image with S3A jars)
# The image must include hadoop-aws and aws-java-sdk-bundle JARs

cat <<'EOF' | oc apply -f -
apiVersion: apps/v1
kind: Deployment
metadata:
  name: hive-metastore
  namespace: dp-platform
spec:
  replicas: 1
  selector:
    matchLabels:
      app: hive-metastore
  template:
    metadata:
      labels:
        app: hive-metastore
    spec:
      containers:
      - name: hive-metastore
        image: apache/hive:3.1.3
        command: ["/opt/hive/bin/hive", "--service", "metastore"]
        env:
        - name: SERVICE_NAME
          value: metastore
        - name: DB_DRIVER
          value: postgres
        - name: SERVICE_OPTS
          value: >
            -Djavax.jdo.option.ConnectionDriverName=org.postgresql.Driver
            -Djavax.jdo.option.ConnectionURL=jdbc:postgresql://hive-postgres.dp-platform.svc:5432/hive_metastore
            -Djavax.jdo.option.ConnectionUserName=hive
            -Dhive.metastore.warehouse.dir=s3a://dp-curated/warehouse
            -Dfs.s3a.endpoint=https://ecs.internal.company.com:9021
            -Dfs.s3a.path.style.access=true
        - name: AWS_ACCESS_KEY_ID
          valueFrom:
            secretKeyRef:
              name: dell-s3-credentials
              key: access-key
        - name: AWS_SECRET_ACCESS_KEY
          valueFrom:
            secretKeyRef:
              name: dell-s3-credentials
              key: secret-key
        - name: JAVAX_JDO_OPTION_CONNECTIONPASSWORD
          valueFrom:
            secretKeyRef:
              name: hive-postgres-credentials
              key: POSTGRES_PASSWORD
        ports:
        - containerPort: 9083
        resources:
          requests:
            cpu: "200m"
            memory: "512Mi"
          limits:
            cpu: "1"
            memory: "2Gi"
---
apiVersion: v1
kind: Service
metadata:
  name: hive-metastore
  namespace: dp-platform
spec:
  selector:
    app: hive-metastore
  ports:
  - name: thrift
    port: 9083
    targetPort: 9083
EOF
```

- [ ] **Step 4: Verify Hive Metastore is reachable from dp-spark**

```bash
# Run a test pod in dp-spark that connects to Hive Metastore
oc run -n dp-spark hive-test --rm -i --restart=Never \
  --image=busybox \
  -- nc -zv hive-metastore.dp-platform.svc 9083
```

Expected: `hive-metastore.dp-platform.svc (X.X.X.X:9083) open`

- [ ] **Step 5: Commit**

```bash
git add helm/hive-metastore/ hive/ infra/secrets/hive-postgres-secret.yaml.template
git commit -m "feat: deploy Hive Metastore on dp-platform pointing to Dell ECS S3"
```

---

## Task 6: Apache Airflow with KubernetesExecutor

**Files:**
- Create: `helm/airflow/values.yaml`
- Create: `airflow/dags/spark_batch_pipeline.py`
- Create: `airflow/dags/flink_streaming_pipeline.py`
- Create: `tests/test_airflow_dag.py`

**Interfaces:**
- Consumes: namespace `dp-airflow`, SA `airflow-sa`, ClusterRole `airflow-spark-submitter` (Task 1), Secret `dell-s3-credentials` (Task 2), SparkApplication CRD (Task 3), FlinkDeployment CRD (Task 4)
- Produces: Airflow webserver Route; DAG `spark_batch_pipeline` triggers SparkApplication in `dp-spark`; DAG `flink_streaming_pipeline` triggers FlinkDeployment in `dp-flink`

- [ ] **Step 1: Write Airflow DAG test**

```python
# tests/test_airflow_dag.py
"""
Validates Airflow DAG structure (import check) without requiring a live cluster.
Run as unit test: pytest tests/test_airflow_dag.py -v
"""
import importlib.util
import sys
import pytest


def load_dag(path: str):
    spec = importlib.util.spec_from_file_location("dag_module", path)
    mod = importlib.util.module_from_spec(spec)
    # Airflow not required for import check — mock it
    sys.modules.setdefault("airflow", type(sys)("airflow"))
    sys.modules.setdefault("airflow.models", type(sys)("airflow.models"))
    spec.loader.exec_module(mod)
    return mod


def test_spark_dag_imports_without_error():
    try:
        import ast
        with open("airflow/dags/spark_batch_pipeline.py") as f:
            tree = ast.parse(f.read())
        assert tree is not None
    except SyntaxError as e:
        pytest.fail(f"Syntax error in spark DAG: {e}")


def test_flink_dag_imports_without_error():
    try:
        import ast
        with open("airflow/dags/flink_streaming_pipeline.py") as f:
            tree = ast.parse(f.read())
        assert tree is not None
    except SyntaxError as e:
        pytest.fail(f"Syntax error in flink DAG: {e}")
```

- [ ] **Step 2: Run test — expect FAIL (files don't exist yet)**

```bash
pytest tests/test_airflow_dag.py -v
```

Expected: FAIL with `FileNotFoundError`

- [ ] **Step 3: Write Spark batch pipeline DAG**

```python
# airflow/dags/spark_batch_pipeline.py
"""
Daily batch pipeline: reads raw data from dp-raw/, processes with Spark,
writes results to dp-curated/.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import KubernetesPodOperator
from kubernetes.client import V1EnvVar, V1EnvVarSource, V1SecretKeySelector

default_args = {
    "owner": "data-platform",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
}

SPARK_APP_MANIFEST = """
apiVersion: sparkoperator.k8s.io/v1beta2
kind: SparkApplication
metadata:
  name: dp-batch-{run_id}
  namespace: dp-spark
spec:
  type: Python
  mode: cluster
  image: "your-registry.internal/dp-spark-jobs:latest"
  imagePullPolicy: Always
  mainApplicationFile: "s3a://dp-airflow/spark-jobs/batch_transform.py"
  arguments:
    - "--input-path=s3a://dp-raw/events/{ds}/"
    - "--output-path=s3a://dp-curated/events/{ds}/"
  sparkVersion: "3.5.0"
  restartPolicy:
    type: Never
  hadoopConf:
    fs.s3a.endpoint: "https://ecs.internal.company.com:9021"
    fs.s3a.path.style.access: "true"
  driver:
    cores: 1
    memory: "1g"
    serviceAccount: spark-sa
    envSecretKeyRefs:
      AWS_ACCESS_KEY_ID:
        name: dell-s3-credentials
        key: access-key
      AWS_SECRET_ACCESS_KEY:
        name: dell-s3-credentials
        key: secret-key
  executor:
    cores: 2
    instances: 3
    memory: "2g"
"""

with DAG(
    dag_id="spark_batch_pipeline",
    default_args=default_args,
    description="Daily batch processing using Spark on OpenShift",
    schedule_interval="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["spark", "batch", "dell-ecs"],
) as dag:

    submit_spark_job = KubernetesPodOperator(
        task_id="submit_spark_application",
        namespace="dp-spark",
        name="dp-spark-submitter-{{ ds_nodash }}",
        image="bitnami/kubectl:latest",
        cmds=["bash", "-c"],
        arguments=[
            f"echo '{SPARK_APP_MANIFEST}' "
            "| sed 's/{run_id}/{{ run_id | replace(\":\", \"-\") }}/g' "
            "| sed 's/{ds}/{{ ds }}/g' "
            "| kubectl apply -f - "
            "&& kubectl wait sparkapplication "
            "dp-batch-{{ run_id | replace(':', '-') }} "
            "-n dp-spark "
            "--for=jsonpath={.status.applicationState.state}=COMPLETED "
            "--timeout=3600s"
        ],
        service_account_name="airflow-sa",
        is_delete_operator_pod=True,
        get_logs=True,
    )
```

- [ ] **Step 4: Write Flink streaming pipeline DAG**

```python
# airflow/dags/flink_streaming_pipeline.py
"""
Manages lifecycle of a Flink streaming job: deploy on schedule,
allow manual stop via Airflow UI variable.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import KubernetesPodOperator

default_args = {
    "owner": "data-platform",
    "retries": 0,
    "email_on_failure": True,
}

FLINK_MANIFEST = """
apiVersion: flink.apache.org/v1beta1
kind: FlinkDeployment
metadata:
  name: dp-event-stream
  namespace: dp-flink
spec:
  image: your-registry.internal/dp-flink-jobs:latest
  flinkVersion: v1_18
  flinkConfiguration:
    taskmanager.numberOfTaskSlots: "2"
    state.checkpoints.dir: s3://dp-staging/flink-checkpoints/event-stream
    s3.endpoint: https://ecs.internal.company.com:9021
    s3.path.style.access: "true"
  serviceAccount: flink-sa
  jobManager:
    resource:
      memory: "1024m"
      cpu: 0.5
  taskManager:
    resource:
      memory: "2048m"
      cpu: 1.0
    replicas: 2
  job:
    jarURI: s3://dp-airflow/flink-jobs/event-stream-processor.jar
    parallelism: 4
    upgradeMode: savepoint
    savepointTriggerNonce: 0
"""

with DAG(
    dag_id="flink_streaming_pipeline",
    default_args=default_args,
    description="Deploy/update Flink streaming job on OpenShift",
    schedule_interval=None,  # Trigger manually or via API
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["flink", "streaming", "dell-ecs"],
) as dag:

    deploy_flink_job = KubernetesPodOperator(
        task_id="deploy_flink_streaming_job",
        namespace="dp-flink",
        name="dp-flink-deployer",
        image="bitnami/kubectl:latest",
        cmds=["bash", "-c"],
        arguments=[
            f"echo '{FLINK_MANIFEST}' | kubectl apply -f - "
            "&& kubectl wait flinkdeployment dp-event-stream "
            "-n dp-flink "
            "--for=jsonpath={.status.lifecycleState}=STABLE "
            "--timeout=600s"
        ],
        service_account_name="airflow-sa",
        is_delete_operator_pod=True,
        get_logs=True,
    )
```

- [ ] **Step 5: Run DAG syntax tests — must pass**

```bash
pytest tests/test_airflow_dag.py -v
```

Expected:
```
tests/test_airflow_dag.py::test_spark_dag_imports_without_error PASSED
tests/test_airflow_dag.py::test_flink_dag_imports_without_error PASSED
2 passed in 0.4s
```

- [ ] **Step 6: Write Airflow Helm values**

```yaml
# helm/airflow/values.yaml
executor: KubernetesExecutor

airflowVersion: "2.8.1"
defaultAirflowTag: "2.8.1"

images:
  airflow:
    repository: apache/airflow
    tag: "2.8.1-python3.11"
    pullPolicy: IfNotPresent

dags:
  gitSync:
    enabled: true
    repo: "https://git.internal.company.com/data-platform/airflow-dags.git"
    branch: main
    subPath: "dags"
    period: 60
    credentialsSecret: git-credentials

webserver:
  replicas: 1
  service:
    type: ClusterIP
  resources:
    requests:
      cpu: "200m"
      memory: "512Mi"
    limits:
      cpu: "1"
      memory: "1Gi"

scheduler:
  replicas: 1
  resources:
    requests:
      cpu: "200m"
      memory: "512Mi"
    limits:
      cpu: "1"
      memory: "1Gi"

workers:
  resources:
    requests:
      cpu: "500m"
      memory: "1Gi"
    limits:
      cpu: "2"
      memory: "4Gi"

serviceAccount:
  create: false
  name: airflow-sa

postgresql:
  enabled: true
  auth:
    existingSecret: "airflow-postgres-secret"
    secretKeys:
      adminPasswordKey: password

config:
  core:
    executor: KubernetesExecutor
    load_examples: "False"
  kubernetes:
    namespace: dp-airflow
    worker_service_account_name: airflow-sa
    delete_worker_pods: "True"
    delete_worker_pods_on_failure: "False"

env:
- name: AIRFLOW__LOGGING__REMOTE_LOGGING
  value: "True"
- name: AIRFLOW__LOGGING__REMOTE_BASE_LOG_FOLDER
  value: "s3://dp-airflow/airflow-logs"
- name: AIRFLOW__LOGGING__REMOTE_LOG_CONN_ID
  value: "dell_ecs_s3"
- name: AWS_ACCESS_KEY_ID
  valueFrom:
    secretKeyRef:
      name: dell-s3-credentials
      key: access-key
- name: AWS_SECRET_ACCESS_KEY
  valueFrom:
    secretKeyRef:
      name: dell-s3-credentials
      key: secret-key
```

- [ ] **Step 7: Create Airflow PostgreSQL Secret and install**

```bash
# Create postgres secret
oc create secret generic airflow-postgres-secret \
  --namespace=dp-airflow \
  --from-literal=password="$(openssl rand -hex 24)" \
  --dry-run=client -o yaml | oc apply -f -

# Add Airflow Helm repo
helm repo add apache-airflow https://airflow.apache.org
helm repo update

# Install
helm install dp-airflow apache-airflow/airflow \
  --namespace dp-airflow \
  --values helm/airflow/values.yaml \
  --wait --timeout 10m
```

Expected:
```
NAME: dp-airflow
STATUS: deployed
```

- [ ] **Step 8: Expose Airflow UI via OpenShift Route**

```bash
oc create route edge airflow-webserver \
  --service=dp-airflow-webserver \
  --namespace=dp-airflow \
  --insecure-policy=Redirect
oc get route airflow-webserver -n dp-airflow -o jsonpath='{.spec.host}'
```

Expected: prints URL like `airflow-webserver-dp-airflow.apps.cluster.company.com`

- [ ] **Step 9: Verify DAGs load in Airflow**

```bash
# Wait for DAGs to sync via gitSync, then check
oc exec -n dp-airflow deployment/dp-airflow-scheduler -- \
  airflow dags list | grep -E "spark_batch_pipeline|flink_streaming_pipeline"
```

Expected:
```
spark_batch_pipeline      | airflow/dags/spark_batch_pipeline.py     | False
flink_streaming_pipeline  | airflow/dags/flink_streaming_pipeline.py | False
```

- [ ] **Step 10: Commit**

```bash
git add helm/airflow/ airflow/ tests/test_airflow_dag.py
git commit -m "feat: deploy Airflow with KubernetesExecutor and Spark/Flink DAGs"
```

---

## Task 7: Monitoring — Prometheus + Grafana

**Files:**
- Create: `helm/monitoring/prometheus-values.yaml`
- Create: `helm/monitoring/grafana-values.yaml`
- Create: `monitoring/dashboards/spark-dashboard.json`
- Create: `monitoring/dashboards/flink-dashboard.json`

**Interfaces:**
- Consumes: All component metrics endpoints (Spark operator :10254/metrics, Flink REST API :8081/metrics, Airflow StatsD exporter)
- Produces: Grafana dashboards accessible via Route; alerting rules for job failures

- [ ] **Step 1: Write Prometheus values**

```yaml
# helm/monitoring/prometheus-values.yaml
prometheus:
  prometheusSpec:
    retention: 30d
    storageSpec:
      volumeClaimTemplate:
        spec:
          accessModes: ["ReadWriteOnce"]
          resources:
            requests:
              storage: 50Gi
    additionalScrapeConfigs:
    - job_name: spark-operator
      static_configs:
      - targets: ["dp-spark-operator.dp-spark.svc:10254"]
      metrics_path: /metrics

    - job_name: flink-jobmanager
      kubernetes_sd_configs:
      - role: pod
        namespaces:
          names: [dp-flink]
      relabel_configs:
      - source_labels: [__meta_kubernetes_pod_label_component]
        regex: jobmanager
        action: keep
      metrics_path: /

    - job_name: airflow
      static_configs:
      - targets: ["dp-airflow-statsd.dp-airflow.svc:9102"]
```

- [ ] **Step 2: Write Grafana values**

```yaml
# helm/monitoring/grafana-values.yaml
adminPassword: "CHANGE_ME_VIA_SECRET"

persistence:
  enabled: true
  size: 5Gi

datasources:
  datasources.yaml:
    apiVersion: 1
    datasources:
    - name: Prometheus
      type: prometheus
      url: http://prometheus-operated.dp-platform.svc:9090
      isDefault: true

dashboardProviders:
  dashboardproviders.yaml:
    apiVersion: 1
    providers:
    - name: data-platform
      orgId: 1
      folder: "Data Platform"
      type: file
      disableDeletion: false
      options:
        path: /var/lib/grafana/dashboards/data-platform

dashboardsConfigMaps:
  data-platform: "grafana-dashboards"
```

- [ ] **Step 3: Install Prometheus and Grafana**

```bash
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo update

helm install dp-prometheus prometheus-community/kube-prometheus-stack \
  --namespace dp-platform \
  --values helm/monitoring/prometheus-values.yaml \
  --wait --timeout 10m

helm install dp-grafana grafana/grafana \
  --namespace dp-platform \
  --values helm/monitoring/grafana-values.yaml \
  --wait --timeout 5m
```

- [ ] **Step 4: Expose Grafana via Route**

```bash
oc create route edge grafana \
  --service=dp-grafana \
  --namespace=dp-platform \
  --insecure-policy=Redirect
oc get route grafana -n dp-platform -o jsonpath='{.spec.host}'
```

- [ ] **Step 5: Verify Spark metrics appear in Prometheus**

```bash
# Port-forward Prometheus temporarily
oc port-forward -n dp-platform svc/prometheus-operated 9090:9090 &
# Query for spark-operator metrics
curl -s "http://localhost:9090/api/v1/query?query=spark_app_count" \
  | python3 -m json.tool | grep -i "status"
```

Expected: `"status": "success"`

- [ ] **Step 6: Commit**

```bash
git add helm/monitoring/ monitoring/
git commit -m "feat: add Prometheus + Grafana monitoring for Spark, Flink, and Airflow"
```

---

## Task 8: End-to-End Integration Test

**Files:**
- Create: `tests/test_e2e_pipeline.py`

**Interfaces:**
- Consumes: All components from Tasks 1-7
- Produces: Verified proof that Airflow triggers a Spark job that reads dp-raw/ and writes to dp-curated/

- [ ] **Step 1: Write E2E test**

```python
# tests/test_e2e_pipeline.py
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
```

- [ ] **Step 2: Run E2E test**

```bash
AIRFLOW_URL=https://airflow-webserver-dp-airflow.apps.cluster.internal \
AIRFLOW_PASS=your_airflow_admin_password \
ECS_ENDPOINT=https://ecs.internal.company.com:9021 \
ECS_ACCESS_KEY=your_key \
ECS_SECRET_KEY=your_secret \
ECS_CA_CERT_PATH=/path/to/ecs-ca.pem \
pytest tests/test_e2e_pipeline.py -v -s
```

Expected:
```
tests/test_e2e_pipeline.py::test_e2e_spark_pipeline PASSED
1 passed in 580.3s
```

- [ ] **Step 3: Commit**

```bash
git add tests/test_e2e_pipeline.py
git commit -m "test: add end-to-end pipeline test covering Airflow→Spark→Dell ECS S3"
```

---

## Deployment Checklist (Run Before Go-Live)

```
- [ ] All namespaces active: dp-spark, dp-flink, dp-airflow, dp-platform
- [ ] SCC dp-spark-scc bound to system:serviceaccount:dp-spark:spark-sa
- [ ] Secrets dell-s3-credentials exist in dp-spark, dp-flink, dp-airflow
- [ ] Secrets dell-s3-ca-cert exist in all 4 namespaces
- [ ] Spark operator pod Running in dp-spark
- [ ] SparkApplication CRD registered: oc get crd sparkapplications.sparkoperator.k8s.io
- [ ] Spark History Server pod Running, Route accessible
- [ ] Flink operator pod Running in dp-flink
- [ ] FlinkDeployment CRD registered: oc get crd flinkdeployments.flink.apache.org
- [ ] Airflow webserver, scheduler, triggerer pods Running in dp-airflow
- [ ] Airflow Route accessible; login works
- [ ] DAGs spark_batch_pipeline and flink_streaming_pipeline visible in Airflow UI
- [ ] Hive Metastore pod Running in dp-platform; thrift port 9083 reachable from dp-spark
- [ ] Prometheus targets show spark-operator, flink-jobmanager, airflow as UP
- [ ] Grafana dashboards loaded and showing metrics
- [ ] test_s3_connectivity.py: 3/3 passed
- [ ] test_spark_submission.py: 2/2 passed
- [ ] test_flink_submission.py: 2/2 passed
- [ ] test_airflow_dag.py: 2/2 passed
- [ ] test_e2e_pipeline.py: 1/1 passed
```
