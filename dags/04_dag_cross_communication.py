from airflow.sdk import dag, task, Context
from typing import Dict, Any

@dag(schedule=None, catchup=False)
def xcom_dag():
    
    """ classic way of passing data using xcom
    @task
    def t1(context: Context):
        val = 42
        context['ti'].xcom_push(key='my_key', value=val)
        
    
    @task
    def t2(context: Context):
        val = context['ti'].xcom_pull(task_ids='t1', key='my_key')
        print(val)
        
    
    t1() >> t2()
    """

    @task
    def t1():
        val = 42
        return 42
    
    @task
    def t2(val: int):
        print(val)

    """
        the below will create 2 xcoms
    """
    @task
    def t3() -> Dict[str, Any]:
        my_val = 53
        my_sentence = "Hello World"
        return {
            "val" : my_val,
            "sentence" : my_sentence
        }

    @task
    def t4(data: Dict[str, Any]):
        print(data['val'])
        print(data['sentence'])

    
    val = t1() 
    t2(val)
    data = t3()
    t4(data)

xcom_dag()
