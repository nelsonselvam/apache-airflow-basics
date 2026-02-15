"""
User Processing DAG - A Learning Example
=========================================
This DAG demonstrates core Airflow concepts:
- TaskFlow API (@task decorator)
- Sensors (waiting for conditions)
- Operators (SQL, Python)
- XCom (cross-communication between tasks)
- Task dependencies (>>)
"""

# ============================================================================
# IMPORTS
# ============================================================================
import logging
from airflow.sdk import PokeReturnValue, dag, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


# ============================================================================
# DAG DEFINITION
# ============================================================================
# The @dag decorator turns this function into a DAG (Directed Acyclic Graph)
# A DAG is a collection of tasks with dependencies between them
@dag(
    description='Extract user data from API, process it, and load into Postgres',
    schedule=None,  # Manual trigger only (no automatic scheduling)
    catchup=False,  # Don't run for past dates
    tags=['learning', 'basics', 'etl', 'postgres', 'sensors', 'taskflow']
)
def user_processing():
    """
    Main DAG function that defines all tasks and their dependencies.
    Tasks are executed in order based on the dependency chain defined at the end.
    """
    
    # ========================================================================
    # TASK 1: CREATE TABLE
    # ========================================================================
    # SQLExecuteQueryOperator: Runs SQL queries against a database
    # This is a "traditional" operator (not using TaskFlow API)
    create_table = SQLExecuteQueryOperator(
        task_id='create_table',  # Unique identifier for this task
        conn_id='postgres_conn',  # Connection ID configured in Airflow UI
        sql="""
            CREATE TABLE IF NOT EXISTS users (
                id INT PRIMARY KEY,
                first_name VARCHAR(255),
                last_name VARCHAR(255),
                email VARCHAR(255),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """
    )
    
    # ========================================================================
    # TASK 2: CHECK API AVAILABILITY (SENSOR)
    # ========================================================================
    # @task.sensor: A special task that waits for a condition to be true
    # Sensors "poke" repeatedly until the condition is met or timeout occurs
    @task.sensor(
        poke_interval=10,  # Check every 10 seconds
        timeout=60  # Give up after 60 seconds
    )
    def is_api_available() -> PokeReturnValue:
        """
        Sensor that checks if the API is available.
        Returns PokeReturnValue with:
        - is_done: True if condition met, False to keep poking
        - xcom_value: Data to pass to downstream tasks via XCom
        """
        import requests
        
        logging.info("Checking API availability...")
        response = requests.get(
            "https://raw.githubusercontent.com/marclamberti/datasets/refs/heads/main/fakeuser.json"
        )
        
        # Check if API responded successfully
        if response.status_code == 200:
            condition = True
            fake_user = response.json()  # Parse JSON response
            logging.info(f"API is available! Status code: {response.status_code}")
            logging.info(f"Retrieved user data: ID={fake_user.get('id', 'N/A')}")
        else:
            condition = False
            fake_user = []
            logging.warning(f"API not available. Status code: {response.status_code}")
        
        # PokeReturnValue tells Airflow:
        # 1. Whether to continue (is_done=True) or keep poking (is_done=False)
        # 2. What data to pass to downstream tasks (xcom_value)
        return PokeReturnValue(is_done=condition, xcom_value=fake_user)
    
    # Call the sensor to create a task instance
    # api_task is an XComArg object that represents the sensor's output
    api_task = is_api_available()
    
    # ========================================================================
    # TASK 3: EXTRACT USER DATA
    # ========================================================================
    # @task: TaskFlow API decorator - simplifies task creation
    # The function parameter automatically receives data from upstream tasks
    @task
    def extract_user(fake_user):
        """
        Extract specific fields from the user data.
        
        Args:
            fake_user: Automatically receives data from api_task via XCom
        
        Returns:
            Dictionary with extracted user fields (passed to downstream via XCom)
        """
        logging.info("Extracting user data from API response...")
        
        extracted_data = {
            "id": fake_user["id"],
            "first_name": fake_user["personalInfo"]["firstName"],
            "last_name": fake_user["personalInfo"]["lastName"],
            "email": fake_user["personalInfo"]["email"]
        }
        
        logging.info(f"Extracted user: {extracted_data['first_name']} {extracted_data['last_name']} (ID: {extracted_data['id']})")
        return extracted_data
    
    # Call extract_user and pass the output from api_task
    # This creates a task dependency: api_task must complete before extract_task runs
    extract_task = extract_user(api_task)
    
    # ========================================================================
    # TASK 4: PROCESS USER DATA
    # ========================================================================
    @task
    def process_user(user_data):
        """
        Process user data and save to CSV file.
        
        Args:
            user_data: Automatically receives data from extract_task via XCom
        """
        import csv
        from datetime import datetime
        
        logging.info(f"Processing user data for: {user_data.get('first_name', 'Unknown')} {user_data.get('last_name', '')}")
        
        # Add timestamp to user data
        user_data["created_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        logging.info(f"Added timestamp: {user_data['created_at']}")
        
        # Write to CSV file in /tmp directory
        # This file will be used by the load_user task
        csv_path = "/tmp/user.csv"
        logging.info(f"Writing user data to CSV file: {csv_path}")
        
        with open(csv_path, "w") as f:
            writer = csv.DictWriter(f, fieldnames=user_data.keys())
            writer.writeheader()  # Write column names
            writer.writerow(user_data)  # Write user data
        
        logging.info(f"Successfully wrote user data to {csv_path}")
    
    # Create task instance - receives data from extract_task
    process_task = process_user(extract_task)
    
    # ========================================================================
    # TASK 5: LOAD USER DATA TO DATABASE
    # ========================================================================
    @task
    def load_user():
        """
        Load user data from CSV file into Postgres database.
        Uses PostgresHook to interact with the database.
        """
        csv_path = '/tmp/user.csv'
        logging.info(f"Loading user data from {csv_path} into Postgres database...")
        
        # PostgresHook: Airflow's way to interact with Postgres
        pg_hook = PostgresHook(postgres_conn_id='postgres_conn')
        
        # copy_expert: Efficient way to bulk load data from CSV
        pg_hook.copy_expert(
            sql="COPY users FROM STDIN WITH CSV HEADER",
            filename=csv_path
        )
        
        logging.info("Successfully loaded user data into Postgres database!")
    
    # Create task instance
    load_task = load_user()
    
    # ========================================================================
    # TASK DEPENDENCIES (THE DAG STRUCTURE)
    # ========================================================================
    # The >> operator defines task execution order (left runs before right)
    # This creates the dependency chain:
    # 
    # create_table → api_task → extract_task → process_task → load_task
    #
    # Note: api_task → extract_task → process_task is already defined
    # by passing outputs as function arguments (implicit dependencies)
    # We just need to add create_table at the start and ensure load_task runs last
    
    create_table >> api_task  # Create table before checking API
    process_task >> load_task  # Load data after processing


# ============================================================================
# DAG INSTANTIATION
# ============================================================================
# This line actually creates the DAG instance that Airflow will discover
# Without this, the DAG won't appear in the Airflow UI
user_processing()
