"""Three tasks: ingest -> detect -> process. Airflow 2.x / Cloud Composer."""
from datetime import timedelta
import hashlib
import logging
import pendulum
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
from api_ingestion import ingest

cfg = {k: Variable.get(k) for k in (
    'env', 'gcs_bucket', 'bq_project', 'bq_dataset', 'bq_location',
    'source_repo', 'source_ref', 'dataproc_service_account', 'subnetwork_uri', 'dataproc_runtime')}
env = cfg['env']
cfg['source_tag'] = Variable.get('source_tag', default_var='')


def failure(context):
    """Best-effort audit, including sensor or Dataproc submission failures."""
    try:
        from google.cloud import bigquery
        run = hashlib.sha256(f"{env}:{context['run_id']}".encode()).hexdigest()[:24]
        params = [bigquery.ScalarQueryParameter('run','STRING',run),
                  bigquery.ScalarQueryParameter('error','STRING',str(context.get('exception','Task failed'))[:2000])]
        client = bigquery.Client(project=cfg['bq_project'])
        client.query(f"""UPDATE `{cfg['bq_project']}.{cfg['bq_dataset']}.pipeline_run_log`
            SET status='FAILED',ended_at=CURRENT_TIMESTAMP(),error_message=@error
            WHERE run_id=@run AND status!='SUCCESS'""", location=cfg['bq_location'],
            job_config=bigquery.QueryJobConfig(query_parameters=params)).result()
    except Exception:
        logging.exception('Audit unavailable; check Airflow task logs')


def meta(name):
    return "{{ ti.xcom_pull(task_ids='api_ingestion')['" + name + "'] }}"

# Some older Google provider versions omit batch from template_fields.
class FlightBatchOperator(DataprocCreateBatchOperator):
    template_fields = tuple(dict.fromkeys((*DataprocCreateBatchOperator.template_fields, 'batch', 'batch_id')))


with DAG('flight_booking_dataproc_bq_dag',
         start_date=pendulum.datetime(2026, 1, 1, tz='UTC'),
         schedule=None if env == 'dev' else '0 3 * * *',
         catchup=False, max_active_runs=1, is_paused_upon_creation=True,
         default_args={'retries': 2, 'retry_delay': timedelta(minutes=2),
                       'on_failure_callback': failure}) as dag:
    api_ingestion = PythonOperator(task_id='api_ingestion', python_callable=ingest,
        op_kwargs={'env':env, 'project':cfg['bq_project'], 'dataset':cfg['bq_dataset'],
                   'bucket':cfg['gcs_bucket'], 'source_repo':cfg['source_repo'],
                   'source_ref':cfg['source_ref'], 'source_tag':cfg['source_tag'], 'location':cfg['bq_location']})
    check_file_arrival = GCSObjectExistenceSensor(task_id='check_file_arrival',
        bucket=cfg['gcs_bucket'], object=meta('path'), google_cloud_conn_id='google_cloud_default',
        timeout=300, poke_interval=30, mode='reschedule')
    args = ['--uri='+meta('uri'), '--project='+cfg['bq_project'],
            '--dataset='+cfg['bq_dataset'], '--location='+cfg['bq_location']]
    args += ['--'+k+'='+meta(k) for k in ('run_id','before','upper','source_count','pages','previous_revision','revision')]
    run_spark_job = FlightBatchOperator(task_id='run_spark_job_on_dataproc_serverless',
        project_id=cfg['bq_project'], region=cfg['bq_location'], gcp_conn_id='google_cloud_default',
        batch_id='flight-'+env+'-'+meta('run_id')+'-{{ ti.try_number }}',
        batch={'pyspark_batch':{'main_python_file_uri':f"gs://{cfg['gcs_bucket']}/spark-job-{env}/spark_transformation_job.py", 'args':args},
               'runtime_config':{'version':cfg['dataproc_runtime']},
               'environment_config':{'execution_config':{'service_account':cfg['dataproc_service_account'],
                                                          'subnetwork_uri':cfg['subnetwork_uri']}}})
    api_ingestion >> check_file_arrival >> run_spark_job
