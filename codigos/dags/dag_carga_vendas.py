from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2026, 5, 25), 
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'dag_automacao_vendas_postgres',
    default_args=default_args,
    description='Roda o script de extração e tratamento de vendas diariamente',
    schedule_interval='@daily',
    catchup=False,
) as dag:

    # Executa o script Python localizado na pasta mapeada do container
    rodar_script_vendas = BashOperator(
        task_id='executar_processamento_vendas',
        bash_command='python /opt/airflow/scripts/processar_vendas.py',
    )

    rodar_script_vendas
