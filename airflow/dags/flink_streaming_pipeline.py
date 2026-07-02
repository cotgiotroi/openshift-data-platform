"""
Manages lifecycle of a Flink streaming job: deploy on schedule,
allow manual stop via Airflow UI variable.

Flink JAR (event-stream-processor.jar) is maintained separately by the
data engineering team and uploaded to s3://dp-airflow/flink-jobs/.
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
    schedule_interval=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["flink", "streaming", "dell-ecs"],
) as dag:

    deploy_flink_job = KubernetesPodOperator(
        task_id="deploy_flink_streaming_job",
        namespace="dp-flink",
        name="dp-flink-deployer",
        image="your-registry.internal/bitnami/kubectl:latest",
        cmds=["bash", "-c"],
        arguments=[
            "cat <<'MANIFEST_EOF' | oc apply -f - && "
            "oc wait flinkdeployment dp-event-stream "
            "-n dp-flink "
            "--for=jsonpath={.status.lifecycleState}=STABLE "
            "--timeout=600s\n"
            + FLINK_MANIFEST
            + "\nMANIFEST_EOF"
        ],
        service_account_name="airflow-sa",
        is_delete_operator_pod=True,
        get_logs=True,
    )
