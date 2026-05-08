from airflow.sdk import dag, task
from datetime import datetime, timedelta

@dag(start_date=datetime(2026,1,1), schedule="@daily")
def my_dag():

    @task
    def training_model_a():
        return 1

    @task
    def training_model_b():
        return 2

    @task
    def training_model_c():
        return 3    

    @task.branch
    def choose_best_model(accuracies: list[int]) -> str:
        best_model_index = accuracies.index(max(accuracies))
        if best_model_index == 0:
            return "deploy_model_a"
        elif best_model_index == 1:
            return "deploy_model_b"
        else:
            return "deploy_model_c"
         
    @task.bash  
    def deploy_model_a():
        return "echo 'Deploying Model A'" 

    @task.bash
    def deploy_model_b():
        return "echo 'Deploying Model B'"
    
    @task.bash
    def deploy_model_c():
        return "echo 'Deploying Model C'"
    
    accuracies = [training_model_a(), training_model_b(), training_model_c()]
    choose_best_model(accuracies) >> [deploy_model_a(), deploy_model_b(), deploy_model_c()]

my_dag()