"""Static checks on the Airflow DAG: it imports cleanly and has the expected shape."""

from pathlib import Path

import pytest

try:  # Airflow 3.x
    from airflow.dag_processing.dagbag import DagBag
except ImportError:  # older layout
    from airflow.models import DagBag

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder=str(DAGS_DIR))
    assert bag.import_errors == {}, bag.import_errors
    return bag.get_dag("csv_to_postgres_dbt")


def test_dag_exists(dag):
    assert dag is not None


def test_tasks(dag):
    assert set(dag.task_ids) == {
        "load_csv", "replace_load", "incremental_load", "load_api", "recipes_load",
    }


def test_both_models_run_after_csv_load(dag):
    assert dag.get_task("load_csv").downstream_task_ids == {"replace_load", "incremental_load"}


def test_api_branch_runs_in_parallel_with_csv_branch(dag):
    assert dag.get_task("load_api").downstream_task_ids == {"recipes_load"}
    assert dag.get_task("load_api").upstream_task_ids == set()
    assert dag.get_task("load_csv").upstream_task_ids == set()


def test_each_task_selects_one_node(dag):
    assert "--select raw_numbers" in dag.get_task("load_csv").bash_command
    assert "--select numbers_replace" in dag.get_task("replace_load").bash_command
    assert "--select numbers_incremental" in dag.get_task("incremental_load").bash_command
    assert "--select source:api+" in dag.get_task("recipes_load").bash_command
