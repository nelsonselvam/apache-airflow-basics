from airflow.sdk import dag, task, Context

@dag(schedule=None, catchup=False)
def branching_dag():
    
    @task
    def t1():
        return 42
    
    @task.branch()
    def branching_task(val: int):
        if(val == 42):
            return ["is_the_answer_to_the_universe", "also_this"] # can return more than one task
        else:
            return "no_idea"

    @task
    def is_the_answer_to_the_universe(val: int):
        print(f"{val} It is the answer to the universe")

    @task
    def no_idea(val: int):
        print(f"{val} I have no idea")

    @task
    def also_this():
        print("Okay this!")

    ## always include all the branches in the downstream
    branching_task(t1()) >> [is_the_answer_to_the_universe(val), no_idea(val), also_this()]
    
    
branching_dag()