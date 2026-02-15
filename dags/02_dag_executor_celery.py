from airflow.sdk import dag, task
from time import sleep

@dag(
    schedule=None, 
    catchup=False,
    tags=['learning', 'celery', 'executor', 'parallel']
)
def celery_dag():
    @task
    def a():
        sleep(5)

    @task
    def b():
        sleep(5)

    @task
    def c():
        sleep(5)

    @task
    def d():
        sleep(5)
    
    a() >> [b() , c()] >> d()

celery_dag()