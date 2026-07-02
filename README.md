# OpenShift Data Platform

Infrastructure-as-code cho data platform trên Red Hat OpenShift 4.14+, sử dụng Apache Spark và Flink để xử lý dữ liệu, Dell EMC ECS S3 làm data lake, và Apache Airflow để orchestration.

## Kiến trúc

```
┌──────────────────────────────────────────────────────────────────────────────────┐
│                          Red Hat OpenShift 4.14+                                 │
│                                                                                  │
│  ┌──────────────────┐   ┌──────────────────┐   ┌──────────────────────────────┐ │
│  │   NS: dp-spark   │   │   NS: dp-flink   │   │       NS: dp-airflow         │ │
│  │                  │   │                  │   │                              │ │
│  │  Spark Operator  │   │  Flink Operator  │   │  Airflow (KubeExecutor)      │ │
│  │  History Server  │   │  JobManager      │   │  DAG: spark_batch_pipeline   │ │
│  │  Driver/Executor │   │  TaskManagers    │   │  DAG: flink_streaming_pipeline│ │
│  └────────┬─────────┘   └────────┬─────────┘   └──────────────┬───────────────┘ │
│           │                      │                             │                 │
│  ┌────────▼──────────────────────▼─────────────────────────────▼───────────────┐ │
│  │                         NS: dp-platform                                     │ │
│  │         Hive Metastore · PostgreSQL · Prometheus · Grafana                  │ │
│  └─────────────────────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────┬────────────────────────────────────────────┘
                                      │  S3 API (HTTPS)
                             ┌────────▼────────┐
                             │   Dell EMC ECS   │
                             │                 │
                             │  dp-raw/        │  ← ingestion landing zone
                             │  dp-staging/    │  ← Spark/Flink intermediate
                             │  dp-curated/    │  ← gold layer (Hive tables)
                             │  dp-airflow/    │  ← DAGs, logs, job artifacts
                             └─────────────────┘
```

### Data Flow

```
Ingest → dp-raw/ → [Spark Batch / Flink Stream] → dp-staging/ → [Spark Refine] → dp-curated/
                                    ↑
                         Airflow DAG orchestrates each step
                         Hive Metastore registers tables on dp-curated/
```

## Tech Stack

| Komponen | Versi | Namespace |
|----------|-------|-----------|
| Red Hat OpenShift | 4.14+ | — |
| Apache Spark | 3.5.x | `dp-spark` |
| spark-on-k8s-operator | 1.4.x | `dp-spark` |
| Apache Flink | 1.18.x | `dp-flink` |
| flink-kubernetes-operator | 1.8.x | `dp-flink` |
| Apache Airflow | 2.8.x | `dp-airflow` |
| Hive Metastore | 3.1.3 | `dp-platform` |
| PostgreSQL | 15 | `dp-platform` |
| Prometheus + Grafana | latest | `dp-platform` |
| Dell EMC ECS | — | External |

## Cấu trúc thư mục

```
.
├── infra/
│   ├── namespaces/         # 4 OpenShift namespaces
│   ├── rbac/               # ServiceAccounts, Roles, RoleBindings
│   ├── scc/                # SecurityContextConstraints cho Spark
│   └── secrets/            # Secret templates (không chứa credentials thật)
├── helm/
│   ├── spark-operator/     # Helm values cho spark-on-k8s-operator
│   ├── flink-operator/     # Helm values cho flink-kubernetes-operator
│   ├── airflow/            # Helm values cho Apache Airflow
│   ├── hive-metastore/     # Helm values cho Hive Metastore
│   └── monitoring/         # Helm values cho Prometheus + Grafana
├── spark/
│   ├── s3a-config.yaml     # ConfigMap: core-site.xml cho S3A → Dell ECS
│   ├── history-server.yaml # Spark History Server Deployment + Route
│   └── sample-spark-app.yaml # Test SparkApplication CRD
├── flink/
│   ├── flink-s3-config.yaml # ConfigMap: Flink S3 + HA config
│   └── sample-flink-job.yaml # Test FlinkDeployment CRD
├── hive/
│   ├── hive-metastore-deployment.yaml # Deployment + Service
│   └── init-schema.sql     # Tham khảo schema (Datanucleus tự tạo)
├── airflow/
│   └── dags/
│       ├── spark_batch_pipeline.py    # DAG: daily Spark batch
│       └── flink_streaming_pipeline.py # DAG: Flink streaming lifecycle
├── monitoring/
│   └── dashboards/
│       ├── spark-dashboard.json
│       └── flink-dashboard.json
└── tests/
    ├── test_s3_connectivity.py    # Validate Dell ECS S3 kết nối
    ├── test_spark_submission.py   # Validate SparkApplication CRD
    ├── test_flink_submission.py   # Validate FlinkDeployment CRD
    ├── test_airflow_dag.py        # Validate DAG syntax (không cần cluster)
    └── test_e2e_pipeline.py       # End-to-end: S3 → Airflow → Spark → S3
```

## Prerequisites

- `oc` CLI đã login vào OpenShift cluster với quyền cluster-admin
- `helm` 3.12+
- Python 3.11+ với `pip install boto3 pytest requests`
- Quyền truy cập Dell ECS: endpoint, access key, secret key, CA cert
- Internal image registry đã mirror các images (xem phần [Image Registry](#image-registry))

## Image Registry

Tất cả images trong repo này dùng prefix `your-registry.internal/`. Trước khi deploy, mirror các images sau vào registry nội bộ của bạn:

| Image gốc | Image nội bộ |
|-----------|--------------|
| `gcr.io/spark-operator/spark-operator:v1beta2-1.4.0-3.5.0` | `your-registry.internal/spark-operator/spark-operator:v1beta2-1.4.0-3.5.0` |
| `gcr.io/spark-operator/spark:v3.5.0` | `your-registry.internal/spark-operator/spark:v3.5.0` |
| `flink:1.18` | `your-registry.internal/flink:1.18` |
| `apache/hive:3.1.3` ⚠️ | `your-registry.internal/apache/hive:3.1.3` |
| `postgres:15` | `your-registry.internal/postgres:15` |
| `apache/airflow:2.8.1-python3.11` | `your-registry.internal/apache/airflow:2.8.1-python3.11` |
| `bitnami/kubectl:latest` | `your-registry.internal/bitnami/kubectl:latest` |

> ⚠️ **Hive image**: `apache/hive:3.1.3` **không có sẵn** S3A JARs (`hadoop-aws`, `aws-java-sdk-bundle`). Bạn phải build custom image trước khi deploy Hive Metastore:
> ```dockerfile
> FROM apache/hive:3.1.3
> ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/hive/lib/
> ADD https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/hive/lib/
> ```

Sau khi có registry nội bộ, tìm và thay `your-registry.internal` trong toàn bộ repo:
```bash
grep -r "your-registry.internal" --include="*.yaml" --include="*.py" -l
```

## Cấu hình

### 1. Cập nhật Dell ECS endpoint

Tìm và thay `https://ecs.internal.company.com:9021` bằng endpoint thực tế:
```bash
grep -r "ecs.internal.company.com" --include="*.yaml" -l
```

### 2. Tạo Secrets

**Dell ECS S3** (áp dụng cho dp-spark, dp-flink, dp-airflow):
```bash
for ns in dp-spark dp-flink dp-airflow; do
  oc create secret generic dell-s3-credentials \
    --namespace=$ns \
    --from-literal=endpoint="https://<your-ecs-endpoint>:<port>" \
    --from-literal=access-key="<your-access-key>" \
    --from-literal=secret-key="<your-secret-key>" \
    --from-literal=region="us-east-1" \
    --dry-run=client -o yaml | oc apply -f -
done
```

**Dell ECS CA Certificate** (nếu dùng self-signed TLS):
```bash
for ns in dp-spark dp-flink dp-airflow dp-platform; do
  oc create secret generic dell-s3-ca-cert \
    --namespace=$ns \
    --from-file=ca.crt=/path/to/ecs-ca.pem \
    --dry-run=client -o yaml | oc apply -f -
done
```

**Hive PostgreSQL**:
```bash
oc create secret generic hive-postgres-credentials \
  --namespace=dp-platform \
  --from-literal=POSTGRES_DB=hive_metastore \
  --from-literal=POSTGRES_USER=hive \
  --from-literal=POSTGRES_PASSWORD="$(openssl rand -hex 24)"
```

**Airflow PostgreSQL**:
```bash
oc create secret generic airflow-postgres-secret \
  --namespace=dp-airflow \
  --from-literal=password="$(openssl rand -hex 24)"
```

**Grafana Admin**:
```bash
oc create secret generic grafana-admin-secret \
  --namespace=dp-platform \
  --from-literal=admin-user=admin \
  --from-literal=admin-password="$(openssl rand -hex 24)"
```

**Git credentials cho Airflow DAG sync**:
```bash
oc create secret generic git-credentials \
  --namespace=dp-airflow \
  --from-literal=username="<git-user>" \
  --from-literal=password="<git-token>"
```

## Thứ tự Deploy

> **Quan trọng:** Deploy theo đúng thứ tự vì các components phụ thuộc lẫn nhau.

### Bước 1: Namespaces, RBAC, SCC
```bash
oc apply -f infra/namespaces/namespaces.yaml
oc apply -f infra/rbac/spark-rbac.yaml
oc apply -f infra/rbac/flink-rbac.yaml
oc apply -f infra/rbac/airflow-rbac.yaml
oc apply -f infra/scc/spark-scc.yaml
```

### Bước 2: Tạo Dell ECS S3 Buckets
```bash
aws --endpoint-url https://<your-ecs-endpoint> s3 mb s3://dp-raw
aws --endpoint-url https://<your-ecs-endpoint> s3 mb s3://dp-staging
aws --endpoint-url https://<your-ecs-endpoint> s3 mb s3://dp-curated
aws --endpoint-url https://<your-ecs-endpoint> s3 mb s3://dp-airflow
```

### Bước 3: Spark Operator
```bash
helm repo add spark-operator https://kubeflow.github.io/spark-operator
helm install dp-spark-operator spark-operator/spark-operator \
  --namespace dp-spark \
  --values helm/spark-operator/values.yaml \
  --wait --timeout 5m

oc apply -f spark/s3a-config.yaml
oc apply -f spark/history-server.yaml
```

### Bước 4: Flink Operator
```bash
helm repo add flink-operator-helm-repo https://downloads.apache.org/flink/flink-kubernetes-operator-1.8.0/
helm install dp-flink-operator flink-operator-helm-repo/flink-kubernetes-operator \
  --namespace dp-flink \
  --values helm/flink-operator/values.yaml \
  --wait --timeout 5m

oc apply -f flink/flink-s3-config.yaml
```

### Bước 5: Hive Metastore
```bash
oc apply -f hive/hive-metastore-deployment.yaml -n dp-platform
oc rollout status deployment/hive-metastore -n dp-platform
```

### Bước 6: Airflow
```bash
helm repo add apache-airflow https://airflow.apache.org
helm install dp-airflow apache-airflow/airflow \
  --namespace dp-airflow \
  --values helm/airflow/values.yaml \
  --wait --timeout 10m

oc create route edge airflow-webserver \
  --service=dp-airflow-webserver \
  --namespace=dp-airflow \
  --insecure-policy=Redirect
```

### Bước 7: Monitoring
```bash
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm install dp-prometheus prometheus-community/kube-prometheus-stack \
  --namespace dp-platform \
  --values helm/monitoring/prometheus-values.yaml \
  --wait --timeout 10m

helm repo add grafana https://grafana.github.io/helm-charts
helm install dp-grafana grafana/grafana \
  --namespace dp-platform \
  --values helm/monitoring/grafana-values.yaml \
  --wait --timeout 5m

oc create route edge grafana \
  --service=dp-grafana \
  --namespace=dp-platform \
  --insecure-policy=Redirect
```

## Kiểm tra

Chạy theo thứ tự sau khi deploy xong:

```bash
# 1. Kiểm tra kết nối Dell ECS S3
ECS_ENDPOINT=https://<endpoint> \
ECS_ACCESS_KEY=<key> \
ECS_SECRET_KEY=<secret> \
ECS_CA_CERT_PATH=/path/to/ca.pem \
pytest tests/test_s3_connectivity.py -v

# 2. Kiểm tra Spark job submission
pytest tests/test_spark_submission.py -v   # ~3 phút

# 3. Kiểm tra Flink cluster
pytest tests/test_flink_submission.py -v   # ~5 phút

# 4. Kiểm tra DAG syntax (không cần cluster)
pytest tests/test_airflow_dag.py -v

# 5. End-to-end test (cần tất cả components running)
AIRFLOW_URL=https://<airflow-route> \
AIRFLOW_PASS=<password> \
ECS_ENDPOINT=https://<endpoint> \
ECS_ACCESS_KEY=<key> \
ECS_SECRET_KEY=<secret> \
pytest tests/test_e2e_pipeline.py -v   # ~10-20 phút
```

## DAGs

| DAG | Schedule | Mô tả |
|-----|----------|--------|
| `spark_batch_pipeline` | `@daily` | Đọc từ `dp-raw/events/{date}/`, xử lý bằng Spark, ghi vào `dp-curated/events/{date}/` |
| `flink_streaming_pipeline` | Manual trigger | Deploy/update Flink streaming job xử lý events real-time |

> **Job artifacts**: DAGs tham chiếu đến `s3a://dp-airflow/spark-jobs/batch_transform.py` và `s3://dp-airflow/flink-jobs/event-stream-processor.jar`. Các files này do data engineering team tạo và upload riêng, không thuộc scope của repo này.

## Deployment Checklist

```
□ Tất cả images đã được mirror vào internal registry
□ Custom Hive image với S3A JARs đã được build và push
□ Dell ECS endpoint và credentials đã được thay thế
□ git-credentials secret tạo trong dp-airflow (cho DAG sync)
□ oc apply -f infra/ thành công
□ Helm releases: dp-spark-operator, dp-flink-operator, dp-airflow, dp-prometheus, dp-grafana
□ Routes accessible: Airflow UI, Spark History Server, Grafana
□ pytest tests/test_s3_connectivity.py → 3/3 passed
□ pytest tests/test_spark_submission.py → 2/2 passed
□ pytest tests/test_flink_submission.py → 2/2 passed
□ pytest tests/test_airflow_dag.py → 4/4 passed
□ pytest tests/test_e2e_pipeline.py → 1/1 passed
```

## Giới hạn đã biết

- **Hive Metastore**: Không có Helm chart chính thức — dùng Deployment manifest thủ công trong `hive/hive-metastore-deployment.yaml`
- **High Availability**: Flink dùng Kubernetes-native HA (không cần ZooKeeper). Airflow Scheduler chạy 1 replica (tăng lên 2 nếu cần HA)
- **Job code**: Repository này chỉ cover platform infrastructure. PySpark jobs và Flink JARs được quản lý riêng bởi data engineering team

## License

Internal use only.
