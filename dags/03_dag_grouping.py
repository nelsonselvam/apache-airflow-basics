# ============================================================================
# TASK GROUPS - Organizing Complex DAGs
# ============================================================================
# This DAG demonstrates @task_group decorator for organizing related tasks
# 
# Key Concepts:
# - Task Groups: Logical grouping of tasks for better organization
# - Nested Task Groups: Task groups can contain other task groups
# - default_args: Apply settings (retries, delays) to all tasks in a group
# - Visual Organization: Groups appear collapsed in Airflow UI
# ============================================================================

from airflow.sdk import dag, task, task_group
from datetime import timedelta

@dag(
    schedule=None, 
    catchup=False,
    tags=['learning', 'task-groups', 'organization', 'nested-groups']
)
def group_by_dag():
    """
    Demonstrates task groups and nested task groups.
    
    DAG Structure:
        a() → tg1 (task group) → d()
                ├── b()
                └── my_nested_group (nested task group)
                        └── c()
    """
    
    # ========================================================================
    # TASK 1: Simple Task (Returns a Value)
    # ========================================================================
    @task
    def a():
        """
        Simple task that returns a value.
        This value will be passed to the task group via XCom.
        """
        return 42
    
    # ========================================================================
    # TASK GROUP 1: tg1 (Parent Task Group)
    # ========================================================================
    # @task_group creates a logical grouping of tasks
    # 
    # default_args: Apply these settings to ALL tasks within this group
    # - retries: Number of times to retry failed tasks (2 times)
    # - retry_delay: Wait time between retries (1 minute)
    # 
    # Benefits:
    # - Cleaner DAG visualization (tasks are grouped in UI)
    # - Shared configuration for related tasks
    # - Better organization for complex workflows
    # ========================================================================
    @task_group(default_args={
        "retries": 2,              # Retry failed tasks 2 times
        "retry_delay": timedelta(minutes=1)  # Wait 1 minute between retries
    })
    def tg1(val: int):
        """
        Task group that receives a value and processes it.
        
        This group contains:
        - Task b: Processes the value
        - Nested task group: Contains task c
        
        Args:
            val: Value passed from task a() via XCom
        """
        
        # ====================================================================
        # TASK 2: Process Value
        # ====================================================================
        @task
        def b(myval: int):
            """
            Task that processes the value from task a.
            Inherits retries=2 and retry_delay=1min from parent task group.
            """
            print(myval * 42)  # Output: 42 * 42 = 1764
        
        # ====================================================================
        # NESTED TASK GROUP: my_nested_group
        # ====================================================================
        # Task groups can be nested inside other task groups!
        # This nested group has DIFFERENT retry settings (3 retries)
        # which OVERRIDE the parent group's settings for tasks inside it
        # ====================================================================
        @task_group(default_args={
            "retries": 3,              # Override: 3 retries (parent has 2)
            "retry_delay": timedelta(minutes=1)
        })
        def my_nested_group():
            """
            Nested task group demonstrating multi-level organization.
            Tasks here inherit retries=3 (overrides parent's retries=2).
            """
            
            # ================================================================
            # TASK 3: Nested Task
            # ================================================================
            @task
            def c():
                """
                Task inside nested group.
                Inherits retries=3 from immediate parent (my_nested_group).
                """
                print("c")
            
            # Execute task c
            c()
        
        # Task Dependencies within tg1:
        # b processes the value, then my_nested_group executes
        b(val) >> my_nested_group()
    
    # ========================================================================
    # TASK 4: Final Task (Outside Task Group)
    # ========================================================================
    @task
    def d():
        """
        Final task that runs after the entire task group completes.
        This task has default retry settings (no custom retries).
        """
        print("d")
    
    # ========================================================================
    # DAG EXECUTION FLOW
    # ========================================================================
    # 1. Task a() runs and returns 42
    # 2. Value 42 is passed to task group tg1
    # 3. Inside tg1:
    #    - Task b receives 42 and prints 1764 (42 * 42)
    #    - Nested group my_nested_group runs
    #      - Task c prints "c"
    # 4. After tg1 completes, task d runs and prints "d"
    # ========================================================================
    val = a()           # Execute task a, store result in val
    tg1(val) >> d()     # Pass val to tg1, then run d after tg1 completes

# Instantiate the DAG
group_by_dag()

