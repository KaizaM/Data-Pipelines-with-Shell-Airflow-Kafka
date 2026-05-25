from airflow.models import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import timedelta
from airflow.operators.bash_operator import BashOperator

dag_args = {
    'owner': 'John Smith',
    'start_date':days_ago(0),
    'email':'thatwizardsemial.dummymail.com',
    'email\_on_failure':True,
    'email\_on_retry':True,
    'retries':1,
    'retry_delay':timedelta(minutes=5)
}

dag = DAG(
    'ETL_toll_data',
    schedule_interval=timedelta(days=1),
    default_args=dag_args,
    description='Apace Airflow Final Assignment',
)

# 2.1
unzip_data = BashOperator(
    task_id='unzip_data',
    bash_command='tar -xvzf /home/project/airflow/dags/finalassignment/tolldata.tgz -C /home/project/airflow/dags/',
    dag=dag
)

# 2.2
extract_data_from_csv = BashOperator(
    task_id='extract_data_from_csv',
    bash_command='cut -d"," -f1,2,3,4 < /home/project/airflow/dags/vehicle_data.csv > /home/project/airflow/dags/csv_data.csv',
    dag=dag
)

# 2.3
extract_data_from_tsv = BashOperator(
    task_id='extract_data_from_tsv',
    bash_command='cut -f5,6,7 < /home/project/airflow/dags/tollplaza-data.tsv > /home/project/airflow/dags/tsv_data.csv',
    dag=dag
)

# 2.4
extract_data_from_fixed_width = BashOperator(
    task_id='extract_data_from_fixed_width',
    bash_command='cut -c 59-68 < /home/project/airflow/dags/payment-data.txt > /home/project/airflow/dags/fixed_width_data.csv',
    dag=dag
)

# 2.5
consolidate_data = BashOperator(
    task_id='consolidate_data',
    bash_command='''paste  
    /home/project/airflow/dags/csv_data.csv
    /home/project/airflow/dags/tsv_data.csv
    /home/project/airflow/dags/fixed_width_data.csv
    > /home/project/airflow/dags/extracted_data.csv''',
    dag=dag
)

# 2.6
transform_data = BashOperator(
    task_id='transform_data',
    bash_command='tr $4=toupper($4) < /home/project/airflow/dags/extracted_data.csv > /home/project/airflow/dags/transformed_data.csv',
    dag=dag
)

# 2.7
unzip_data >> extract_data_from_csv >> extract_data_from_tsv >> extract_data_from_fixed_width >> consolidate_data >> transform_data
