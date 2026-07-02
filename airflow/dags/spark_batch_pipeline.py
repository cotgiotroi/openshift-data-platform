"""
Daily batch pipeline: reads raw data from dp-raw/, processes with Spark,
writes results to dp-curated/.

Job artifact (batch_transform.py) is maintained separately by the data
engineering team and uploaded to s3a://dp-airflow/spark-jobs/.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import KubernetesPodOperator

default_args = {
    "owner": "data-platform",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
}

SPARK_APP_TEMPLATE = """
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
    fs.s3a.connection.ssl.enabled: "true"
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
        image="your-registry.internal/bitnami/kubectl:latest",
        cmds=["bash", "-c"],
        arguments=[
            "cat <<'MANIFEST_EOF' | "
            "sed 's/{run_id}/{{ run_id | replace(\":\", \"-\") | replace(\"+\", \"-\") }}/g' | "
            "sed 's/{ds}/{{ ds }}/g' | "
            "oc apply -f - && "
            "oc wait sparkapplication "
            "dp-batch-{{ run_id | replace(':', '-') | replace('+', '-') }} "
            "-n dp-spark "
            "--for=jsonpath={.status.applicationState.state}=COMPLETED "
            "--timeout=3600s\n"
            + SPARK_APP_TEMPLATE
            + "\nMANIFEST_EOF"
        ],
        service_account_name="airflow-sa",
        is_delete_operator_pod=True,
        get_logs=True,
    )
