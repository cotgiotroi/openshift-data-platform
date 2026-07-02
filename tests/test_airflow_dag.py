"""
Validates Airflow DAG Python syntax without requiring Airflow to be installed.
Run: pytest tests/test_airflow_dag.py -v
"""
import ast
import pytest


def _parse_dag(path: str) -> ast.Module:
    with open(path) as f:
        source = f.read()
    return ast.parse(source)


def test_spark_dag_syntax():
    tree = _parse_dag("airflow/dags/spark_batch_pipeline.py")
    assert tree is not None


def test_flink_dag_syntax():
    tree = _parse_dag("airflow/dags/flink_streaming_pipeline.py")
    assert tree is not None


def _get_dag_ids(tree: ast.Module) -> list:
    ids = []
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "DAG"):
            continue
        # positional: DAG("my_dag_id", ...)
        if node.args and isinstance(node.args[0], ast.Constant):
            ids.append(node.args[0].value)
        # keyword: DAG(dag_id="my_dag_id", ...)
        for kw in node.keywords:
            if kw.arg == "dag_id" and isinstance(kw.value, ast.Constant):
                ids.append(kw.value.value)
    return ids


def test_spark_dag_has_dag_definition():
    tree = _parse_dag("airflow/dags/spark_batch_pipeline.py")
    assert "spark_batch_pipeline" in _get_dag_ids(tree), "DAG id 'spark_batch_pipeline' not found"


def test_flink_dag_has_dag_definition():
    tree = _parse_dag("airflow/dags/flink_streaming_pipeline.py")
    assert "flink_streaming_pipeline" in _get_dag_ids(tree), "DAG id 'flink_streaming_pipeline' not found"
