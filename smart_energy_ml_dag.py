#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""
Example Airflow DAG that shows how to use BigQueryExecuteQueryOperator
and BigQueryToGCSOperator to build a simple ETL pipeline for smart energy data.
The pipeline now also includes a machine learning model training and prediction step.
"""

from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryExecuteQueryOperator
from airflow.providers.google.cloud.operators.bigquery_to_gcs import BigQueryToGCSOperator

PROJECT_ID = "{{ var.value.gcp_project_id }}"
DATASET_NAME = "smart_energy"
TABLE_NAME = "consumption_data"
CLEANSED_TABLE = "cleansed_consumption_data"
BUCKET_NAME = "{{ var.value.gcs_bucket_name }}"
GCS_DESTINATION_OBJECT = f"cleansed_data/cleansed_consumption_{{{{ ds }}}}.csv"
MODEL_NAME = "consumption_predictor_model"
PREDICTIONS_TABLE = "consumption_predictions"

# Define the SQL for data ingestion and preprocessing
INGEST_DATA_SQL = f"""
    LOAD DATA OVERWRITE {PROJECT_ID}.{DATASET_NAME}.{TABLE_NAME}
    FROM FILES (
        format = 'CSV',
        uris = ['gs://{{{{ var.value.gcs_bucket_name }}}}/raw_data/consumption_data_{{{{ ds }}}}.csv']
    );
"""

PREPROCESS_DATA_SQL = f"""
    CREATE OR REPLACE TABLE {PROJECT_ID}.{DATASET_NAME}.{CLEANSED_TABLE} AS
    SELECT
        CAST(timestamp AS TIMESTAMP) AS record_timestamp,
        consumption,
        device_id,
        EXTRACT(HOUR FROM CAST(timestamp AS TIMESTAMP)) AS hour_of_day,
        EXTRACT(DAYOFWEEK FROM CAST(timestamp AS TIMESTAMP)) AS day_of_week
    FROM {PROJECT_ID}.{DATASET_NAME}.{TABLE_NAME}
    WHERE consumption > 0
    AND consumption IS NOT NULL;
"""

# Define the SQL for model training
TRAIN_MODEL_SQL = f"""
    CREATE OR REPLACE MODEL {PROJECT_ID}.{DATASET_NAME}.{MODEL_NAME}
    OPTIONS(model_type='linear_reg',
            input_label_cols=['consumption']) AS
    SELECT
        consumption,
        hour_of_day,
        day_of_week
    FROM {PROJECT_ID}.{DATASET_NAME}.{CLEANSED_TABLE}
    WHERE record_timestamp < '{{{{ ds }}}}';
"""

# Define the SQL for making predictions
PREDICT_SQL = f"""
    CREATE OR REPLACE TABLE {PROJECT_ID}.{DATASET_NAME}.{PREDICTIONS_TABLE} AS
    SELECT
        t2.*,
        predicted_consumption
    FROM ML.PREDICT(MODEL {PROJECT_ID}.{DATASET_NAME}.{MODEL_NAME},
                    (SELECT * FROM {PROJECT_ID}.{DATASET_NAME}.{CLEANSED_TABLE})) AS t1
    JOIN {PROJECT_ID}.{DATASET_NAME}.{CLEANSED_TABLE} AS t2
    ON t1.hour_of_day = t2.hour_of_day AND t1.day_of_week = t2.day_of_week;
"""

with DAG(
    dag_id="smart_energy_etl_with_ml",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule=None,
    tags=["example", "bigquery", "ml"],
) as dag:
    # [START howto_operator_bigquery_execute_query]
    ingest_data = BigQueryExecuteQueryOperator(
        task_id="ingest_data",
        sql=INGEST_DATA_SQL,
        use_legacy_sql=False,
    )
    # [END howto_operator_bigquery_execute_query]

    # [START howto_operator_bigquery_execute_query_2]
    transform_data = BigQueryExecuteQueryOperator(
        task_id="transform_data",
        sql=PREPROCESS_DATA_SQL,
        use_legacy_sql=False,
    )
    # [END howto_operator_bigquery_execute_query_2]

    # [START howto_operator_bigquery_execute_query_3]
    train_model = BigQueryExecuteQueryOperator(
        task_id="train_model",
        sql=TRAIN_MODEL_SQL,
        use_legacy_sql=False,
    )
    # [END howto_operator_bigquery_execute_query_3]

    # [START howto_operator_bigquery_execute_query_4]
    predict_consumption = BigQueryExecuteQueryOperator(
        task_id="predict_consumption",
        sql=PREDICT_SQL,
        use_legacy_sql=False,
    )
    # [END howto_operator_bigquery_execute_query_4]

    # [START howto_operator_bigquery_to_gcs]
    export_to_gcs = BigQueryToGCSOperator(
        task_id="export_to_gcs",
        source_project_dataset_table=f"{PROJECT_ID}.{DATASET_NAME}.{CLEANSED_TABLE}",
        destination_cloud_storage_uris=[f"gs://{BUCKET_NAME}/{GCS_DESTINATION_OBJECT}"],
    )
    # [END howto_operator_bigquery_to_gcs]

    # Set the dependencies for the tasks
    ingest_data >> transform_data
    transform_data >> [train_model, export_to_gcs]
    train_model >> predict_consumption
