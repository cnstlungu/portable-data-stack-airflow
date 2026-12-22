# Portable Airflow Data Stack

This application is an Analytics suite for an imaginary company selling postcards. The company sells both directly but also through resellers in the majority of European countries.

## Stack

- Airflow
- Docker (Docker Compose)
- DuckDB
- dbt core
- Superset



## Interested in the data model?

Generation of example data and the underlying dbt-core model is available in the [postcard-company-datamart](https://github.com/cnstlungu/postcard-company-datamart) project

## For implementations using other tools, using the same data model, check the below:

- [portable-data-stack-mage](https://github.com/cnstlungu/portable-data-stack-mage)
- [portable-data-stack-dagster](https://github.com/cnstlungu/portable-data-stack-dagster)
- [portable-data-stack-sqlmesh](https://github.com/cnstlungu/portable-data-stack-sqlmesh)

Implementations not using the same dbt-core model:

- [portable-data-stack-bruin](https://github.com/cnstlungu/portable-data-stack-bruin)
- [postcard-company-dataform](https://github.com/cnstlungu/postcard-company-dataform)


The Airflow / docker-compose setup is based on the [official Airflow docker-compose example](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html#fetching-docker-compose-yaml)

## Setup

1. Copy `.env.example` to `.env` and set your desired credentials. Remember to never commit files containing passwords or any other sensitive information.

   The `SUPERSET_SECRET_KEY`, `AIRFLOW_API_SECRET_KEY`, and `AIRFLOW_JWT_SECRET`
   values in `.env.example` are placeholders that every fork of this repository
   shares (used to sign Superset session cookies and Airflow API sessions/JWTs).
   Generate your own before the stack is reachable by anyone but you:

   ```bash
   openssl rand -base64 42
   ```

   On Linux, ensure the local Airflow directories exist and match your user ID (`AIRFLOW_UID`):

   ```bash
   mkdir -p airflow/logs airflow/plugins
   ```

2. With **Docker Engine** installed, change directory to the root folder of the project (also the one that contains `docker-compose.yml`) and run

    `docker compose up --build`

    Note that this may take several minutes to complete. Check out the console to see when the Airflow interface is ready. DuckDB will create `shared/db/datamart.duckdb` automatically on the first pipeline run.

3. Once the Docker suite has finished loading, open up [Airflow](http://localhost:8080) and execute:

- `run_dbt` - **run this first.** It installs dependencies, seeds, compiles and runs the whole project in one go.
- `run_dbt_individual_models` - runs the models one at a time, building one Airflow task per model. It derives those tasks from dbt's compiled `manifest.json`, so it only has something to do once `run_dbt` has compiled the project at least once.

Note that given the way DuckDB works, the run_dbt_individual_models will run each task sequentially, potentially taking a few minutes to go through all of them.

4. After the successful processing of the DAGs, you can either analyze the data using the querying and visualization tools provided by Superset (available locally on port 8088), or query the Data Warehouse by connecting to the DuckDB database file found in the `shared/db/datamart.duckdb` file.


### Demo Credentials

Demo credentials can be configured in `.env`. For Airflow they default to:

* `_AIRFLOW_WWW_USER_USERNAME=airflow`
* `_AIRFLOW_WWW_USER_PASSWORD=airflow`

For Superset they default to:

* `SUPERSET_ADMIN=admin`
* `SUPERSET_PASSWORD=admin`

### Ports exposed locally
* Airflow: 8080
* Superset: 8088


### General flow

1. Generate test data as parquet files using Python

> **_NOTE:_**  The data is fictional and automatically generated. Any similarities with existing persons, entities, products or businesses are purely coincidental.

2. Import data to the staging area in the Data Warehouse (DuckDB)
3. Model data, build fact and dimension tables, load the Data Warehouse using dbt core
    - installs dbt dependencies
    - seeds the database with static data (e.g. geography)
    - runs the model
    - tests the model
4. Analyze and visually explore the data using Superset or directly query the Data Warehouse database instance



## Overview of architecture

The docker process will begin building the application suite. The suite is made up of the following services, each within its own docker container:
* **generator**: a Python script, from the [postcard-company-datamart](https://github.com/cnstlungu/postcard-company-datamart) project, that generates the example data and exports it to parquet files
* **dbt**: copies the data model from the [postcard-company-datamart](https://github.com/cnstlungu/postcard-company-datamart) project into `dbt/postcard_company`, where Airflow runs it. Edits you make there survive restarts; they are replaced only when `DATAMART_REF` moves to a different version of the model.
* **airflow**: this is the orchestrator tool that will trigger the ETL tasks; its GUI is locally available on port 8080; 
* **superset**: this contains the web-based Business Intelligence application we will use to explore the data; exposed on port 8088; built from the [postcard-company-datamart](https://github.com/cnstlungu/postcard-company-datamart) project, dashboard included.

The generator, the dbt project and Superset with its dashboard are not kept in this repository. Docker builds them straight from [postcard-company-datamart](https://github.com/cnstlungu/postcard-company-datamart), by git URL, at the tag set by `DATAMART_REF` in `docker-compose.yml`, so every portable data stack runs the same model and the same dashboard. To build from a newer tag or a branch instead:

```bash
DATAMART_REF=main docker compose build
```


![Apache Airflow](resources/demo_airflow.png "Orchestration")


After the DAGs have completed you can either analyze the data using the querying and visualization tools provided by Superset (available locally on port 8088), or query the Data Warehouse by connecting to the DuckDB database file found in the `shared/db/datamart.duckdb` file.

![Apache Superset](resources/demo_dashboard.png "Superset")
