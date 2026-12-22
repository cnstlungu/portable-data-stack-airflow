import json
import shutil
from datetime import timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
import pendulum

# Constants
DBT_PATH = '/datamart/postcard_company'
DBT_BIN = shutil.which("dbt") or "/home/airflow/.local/bin/dbt"

default_args = {
    'owner': 'data-team',
    'pool': 'duckdb_writer',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=2),
}

dag = DAG(
    dag_id="run_dbt_individual_models",
    default_args=default_args,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    description="A dbt wrapper for Airflow",
    schedule='@once',
    catchup=False,
    max_active_runs=1,  # Prevent concurrent DuckDB write locks
    max_active_tasks=1,  # Ensure serial execution to avoid DuckDB lock conflicts
    tags=['dbt', 'transformation', 'individual-models'],
    doc_md="""
    ### dbt Individual Model Pipeline
    
    Runs dbt models individually based on the compiled manifest.json file.
    Each model is executed as a separate task with its own test task.
    
    **Workflow:**
    1. **deps**: Install dbt dependencies
    2. **seed**: Load static reference data
    3. **Individual models**: Run each model separately (respects dependencies)
    4. **Individual tests**: Test each model after it runs
    
    **Note:** Tasks run serially (max_active_tasks=1) to prevent DuckDB file locking issues.
    """
)

# Adapted from https://docs.astronomer.io/learn/airflow-dbt

MANIFEST_PATH = f"{DBT_PATH}/target/manifest.json"


def load_manifest():
    """Load dbt manifest.json, or None when it has not been generated yet."""
    try:
        with open(MANIFEST_PATH) as f:
            return json.load(f)
    except FileNotFoundError:
        return None


def make_dbt_task(node, dbt_verb):
    """Returns an Airflow operator to run or test an individual model."""
    GLOBAL_CLI_FLAGS = "--no-write-json"
    model = node.split(".")[-1]

    if dbt_verb == "run":
        dbt_task = BashOperator(
            task_id=node,
            bash_command=f"""
            umask 000 &&
            cd {DBT_PATH} &&
            {DBT_BIN} {GLOBAL_CLI_FLAGS} {dbt_verb} --select {model}
            """,
            dag=dag,
        )

    elif dbt_verb == "test":
        node_test = node.replace("model.", "test.", 1)
        dbt_task = BashOperator(
            task_id=node_test,
            bash_command=f"""
            umask 000 &&
            cd {DBT_PATH} &&
            {DBT_BIN} {GLOBAL_CLI_FLAGS} {dbt_verb} --select {model}
            """,
            dag=dag,
        )

    return dbt_task


# Load the manifest and build one task per model.
#
# The manifest only exists once dbt has compiled. On a fresh checkout the dbt
# container has done nothing but check the project out, so there is no manifest.
# This DAG used to render with just deps and seed in that case, then run green
# having built no models at all. Surface it instead of succeeding silently.
data = load_manifest()

if data is None:
    with dag:
        BashOperator(
            task_id="dbt_manifest_missing",
            retries=0,
            bash_command=(
                f'echo "No dbt manifest at {MANIFEST_PATH}." >&2; '
                'echo "Run the run_dbt DAG first: it compiles the project. '
                'This DAG builds one task per model from the compiled manifest, '
                'so it has nothing to build until that exists." >&2; '
                "exit 1"
            ),
        )
else:
    dbt_tasks = {}
    for node in data["nodes"].keys():
        if node.split(".")[0] == "model":
            node_test = node.replace("model.", "test.", 1)

            dbt_tasks[node] = make_dbt_task(node, "run")
            dbt_tasks[node_test] = make_dbt_task(node, "test")

    # Setup tasks
    dbt_deps = BashOperator(
        task_id='dbt_deps',
        dag=dag,
        bash_command=f'umask 000 && cd {DBT_PATH} && {DBT_BIN} deps'
    )

    dbt_seed = BashOperator(
        task_id='dbt_seed',
        dag=dag,
        bash_command=f'umask 000 && cd {DBT_PATH} && {DBT_BIN} seed'
    )

    dbt_deps >> dbt_seed

    # Set up task dependencies
    for node in data["nodes"].keys():
        if node.split(".")[0] == "model":
            # Set dependency to run tests on a model after model run finishes
            node_test = node.replace("model.", "test.", 1)
            dbt_tasks[node] >> dbt_tasks[node_test]

            # Set all model -> model dependencies; root models follow dbt_seed
            upstream_models = [
                upstream_node
                for upstream_node in data["nodes"][node]["depends_on"]["nodes"]
                if upstream_node.split(".")[0] == "model" and upstream_node in dbt_tasks
            ]
            if upstream_models:
                for upstream_node in upstream_models:
                    dbt_tasks[upstream_node] >> dbt_tasks[node]
            else:
                dbt_seed >> dbt_tasks[node]
