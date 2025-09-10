from airflow.decorators import dag
from airflow.models import Variable
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from pendulum import datetime
from ml.tasks.main import extract_preprocess
from helper.callbacks.slack_notifier import slack_notifier
from airflow.decorators import task_group,task
import numpy as np
import pandas as pd
from sklearn import datasets
from imblearn.over_sampling import SMOTE
from sklearn.ensemble import RandomForestClassifier, GradientBoostingClassifier, VotingClassifier
from sklearn.model_selection import train_test_split,GridSearchCV
from sklearn.metrics import accuracy_score
from helper.s3 import S3
from sklearn.svm import SVC
import time
import pickle
import io
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

# For slack alerting
default_args = {
    'on_failure_callback': slack_notifier
}

# Define the DAG with its properties
@dag(
    dag_id='churn_ml',
    description='Extract data and load into warehouse area',
    start_date=datetime(2024, 9, 1, tz="Asia/Jakarta"),
    schedule=None,
    catchup=False,
    default_args=default_args
)


def churn_ml():
    """
    DAG function to extract data and load it into the warehouse area.
    It also triggers the next DAG for loading data into the warehouse.
    """
    # Get the incremental mode from Airflow Variables
    incremental_mode = Variable.get('CHURN_STAGING_INCREMENTAL_MODE')
    incremental_mode = eval(incremental_mode)  # Convert string to boolean

    # Define the task to trigger the next DAG
    trigger_data_validation = TriggerDagRunOperator(
        task_id='trigger_data_validation',
        trigger_dag_id="data_validation",
        trigger_rule="none_failed"
    )

    @task
    def train():
        key = f"preprocessed/processed.csv"
        data = S3.pull(aws_conn_id='s3-conn', bucket_name='churn', key=key)
        data['geography'] = data.geography.astype(float)
        data['gender'] = data.gender.astype(float)
        data['tenure'] = data.tenure.astype(float)
        data['numofproducts'] = data.numofproducts.astype(float)
        data['hascrcard'] = data.hascrcard.astype(float)
        data['isactivemember'] = data.isactivemember.astype(float)

        data['exited'] = data.exited.astype(str)
        y=data['exited']
        X=data.drop('exited',  axis='columns')
        X_train, X_test, y_train, y_test = train_test_split( 
            X, 
            y, 
            test_size = 0.2, random_state=17
        ) 

        #SMOTE (for imbalanced data)
        over = SMOTE(sampling_strategy='auto', random_state=33)
        X_train, y_train = over.fit_resample(X_train, y_train)

        # Random Forest
        params={"bootstrap": True,
            "criterion": "gini",
            "max_depth": 6,
            "min_samples_leaf": 5,
            "min_samples_split": 2,
            "n_estimators": 100}

        rf = RandomForestClassifier(**params)
        
        start_time1 = time.time()

        model_rf = rf.fit(X_train, y_train)

        end_time1 = time.time()
        elapsed_time1 = end_time1 - start_time1

        # Save the trained model to a pickle file
        pkl_rf=pickle.dumps(model_rf)

        # Push DataFrame to S3
        s3_hook = S3Hook(aws_conn_id='s3-conn')
        s3_hook.load_file_obj(file_obj=io.BytesIO(pkl_rf), key='model/random_forest.pkl', bucket_name='churn', replace=True)
        y_pred_rf = rf.predict(X_test) 
        accuracy_rf = accuracy_score(y_test, y_pred_rf) 

        # Support Vector Classifier
        params2 = {"C":2.0, "kernel":"rbf", "gamma":"scale"} 
        svc = SVC(**params2)

        start_time2 = time.time()


        model_svc=svc.fit(X_train, y_train)
        end_time2 = time.time()
        elapsed_time2 = end_time2 - start_time2

        # Save the trained model to a pickle file
        pkl_svc=pickle.dumps(model_svc)

        # Push DataFrame to S3
        s3_hook = S3Hook(aws_conn_id='s3-conn')
        s3_hook.load_file_obj(file_obj=io.BytesIO(pkl_svc), key='model/svc.pkl', bucket_name='churn', replace=True)


        y_pred_svc = svc.predict(X_test) 
        accuracy_svc = accuracy_score(y_test, y_pred_svc) 

        result = [['Random Forest', accuracy_rf, elapsed_time1],
            ['SVC', accuracy_svc, elapsed_time2]]
        columns = ['Model', 'Accuracy', 'Time']

        summary_model = pd.DataFrame(result, columns=columns)
        S3.push(
                    aws_conn_id='s3-conn',
                    bucket_name='churn',
                    key='model/summary_model.csv',
                    string_data=summary_model.to_csv(index=False)
                )

        


    # Define the task dependencies
    extract_preprocess(incremental=incremental_mode) >> train()

# Instantiate the DAG
churn_ml()