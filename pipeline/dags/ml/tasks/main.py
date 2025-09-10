from airflow.decorators import task_group,task
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from airflow.datasets import Dataset

from ml.tasks.extract import Extract
from ml.tasks.train import Train


@task_group()
def extract_preprocess(incremental: bool):
    """
    Task group to handle extraction of data from both database and API.
    
    Args:
        incremental (bool): Flag to determine if the extraction is incremental or full.
    """
    
    @task_group()
    def churn():
        """
        Task group to handle extraction of data from the database.
        """
        table_to_extract = eval(Variable.get("CHURN_STAGING__table_to_extract_and_load"))
        
        for table_name, info in table_to_extract.items():
            schema = info[0]
            
            current_task = PythonOperator(
                task_id=f"{schema}.{table_name}",
                python_callable=Extract._db,
                op_kwargs={
                    'schema': schema,
                    'table_name': table_name,
                    'incremental': incremental
                },
                outlets=[Dataset(f"s3://processed/processed_data.csv")]
            )
            
            current_task  # Register the task

    
    if incremental:
        churn()
    else:
        churn()


@task()
def train():
    train_task = PythonOperator(
                task_id=f"train_model",
                python_callable=Train.train,
                outlets=[Dataset(f"s3://model/*.csv")]
            )
            
    train_task


