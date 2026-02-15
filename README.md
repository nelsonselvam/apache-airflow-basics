# Apache Airflow Learning Guide

> A comprehensive guide to understanding and working with Apache Airflow 3.0

---

## 📖 Introduction to Airflow (In Simple Terms)

Imagine you have a series of tasks that need to happen in a specific order every day - like a morning routine:
1. Wake up
2. Brush teeth
3. Make coffee
4. Check emails

**Apache Airflow** is like a smart scheduler and task manager for your data pipelines. Instead of manually running scripts or remembering to execute tasks in order, Airflow:

- **Schedules** tasks to run automatically (daily, hourly, or based on events)
- **Manages dependencies** (ensures Task B only runs after Task A succeeds)
- **Monitors** execution and alerts you when things fail
- **Retries** failed tasks automatically
- **Provides a UI** to visualize and manage everything

Think of it as a **"project manager for your data workflows"** - it orchestrates complex data pipelines, ensuring everything runs in the right order at the right time.

---

## 🎯 The Airflow Quadrant

<table>
<tr>
<td width="50%" valign="top">

### **WHAT** is Airflow?
- Workflow orchestration platform
- Open-source task scheduler
- Python-based framework
- Data pipeline automation tool
- Directed Acyclic Graph (DAG) executor

</td>
<td width="50%" valign="top">

### **WHY** use Airflow?
- Automate repetitive data tasks
- Handle complex dependencies
- Monitor pipeline health
- Scale data operations
- Version control workflows (code-as-config)
- Rich ecosystem of integrations

</td>
</tr>
<tr>
<td width="50%" valign="top">

### **HOW** does it work?
- Define workflows as Python code (DAGs)
- Scheduler monitors DAGs and triggers tasks
- Executor runs tasks (Local, Celery, Kubernetes)
- Workers execute the actual task logic
- Metadata database tracks state
- Web UI for monitoring and management

</td>
<td width="50%" valign="top">

### **WHEN/WHERE** to use it?
**When:**
- ETL/ELT pipelines
- Data warehouse loading
- ML model training pipelines
- Report generation
- API data ingestion

**Where:**
- On-premises servers
- Cloud (AWS, GCP, Azure)
- Kubernetes clusters
- Docker containers

</td>
</tr>
</table>

---

## ✅ Developer Learning Checklist

### **Fundamentals** (Start Here)
- [ ] Understand what a DAG (Directed Acyclic Graph) is
- [ ] Learn the difference between DAG definition and DAG run
- [ ] Understand task dependencies (`>>` operator)
- [ ] Learn about task states (success, failed, running, skipped)
- [ ] Understand scheduling intervals (`@daily`, `@hourly`, cron expressions)

### **Core Concepts**
- [ ] **Operators** - Pre-built task templates (PythonOperator, BashOperator, etc.)
- [ ] **Sensors** - Tasks that wait for conditions to be met
- [ ] **Hooks** - Interfaces to external systems (databases, APIs)
- [ ] **XCom** - Cross-communication between tasks
- [ ] **TaskFlow API** - Modern `@task` decorator approach
- [ ] **Connections** - Storing credentials securely
- [ ] **Variables** - Global configuration values

### **Advanced Topics**
- [ ] **Assets (Airflow 3.0)** - Data-aware scheduling
- [ ] **Dynamic Task Mapping** - Generate tasks at runtime
- [ ] **Branching** - Conditional task execution
- [ ] **SubDAGs & TaskGroups** - Organizing complex workflows
- [ ] **Custom Operators** - Building reusable components
- [ ] **Executors** - LocalExecutor vs CeleryExecutor vs KubernetesExecutor
- [ ] **Providers** - Plugin ecosystem for integrations

### **Operations & Best Practices**
- [ ] DAG testing and debugging
- [ ] Monitoring and alerting
- [ ] Performance optimization
- [ ] Error handling and retries
- [ ] Idempotency in tasks
- [ ] Security and access control

---

## 🔄 DAG Creation & Execution Flow

```mermaid
sequenceDiagram
    participant Dev as Developer
    participant File as DAG File (.py)
    participant Scheduler as Airflow Scheduler
    participant DB as Metadata DB
    participant Executor as Executor
    participant Worker as Worker
    participant UI as Web UI

    Dev->>File: 1. Write DAG definition (Python)
    File->>File: 2. Define tasks & dependencies
    Dev->>File: 3. Save to /dags folder
    
    Note over Scheduler: DAG Discovery & Parsing
    Scheduler->>File: 4. Scan /dags folder
    Scheduler->>Scheduler: 5. Parse DAG file
    Scheduler->>DB: 6. Register DAG in database
    
    Note over Scheduler: DAG Scheduling
    Scheduler->>Scheduler: 7. Check schedule interval
    Scheduler->>DB: 8. Create DAG run instance
    Scheduler->>DB: 9. Create task instances
    
    Note over Executor: Task Execution
    Scheduler->>Executor: 10. Queue tasks (respecting dependencies)
    Executor->>Worker: 11. Assign task to worker
    Worker->>Worker: 12. Execute task logic
    Worker->>DB: 13. Update task state (running → success/failed)
    
    Note over UI: Monitoring
    UI->>DB: 14. Query DAG/task status
    DB->>UI: 15. Return current state
    UI->>Dev: 16. Display in web interface
```

---

## 🏗️ Airflow Components

### **Core Components**

| Component | Purpose | Description |
|-----------|---------|-------------|
| **Web Server** | UI & API | Provides web interface for monitoring and managing DAGs |
| **Scheduler** | Orchestration | Monitors DAGs, triggers tasks, manages dependencies |
| **Executor** | Task Distribution | Determines how/where tasks run (local, distributed, etc.) |
| **Worker** | Task Execution | Processes that actually run the task logic |
| **Metadata Database** | State Management | Stores DAG definitions, task states, connections, variables |
| **DAG Processor** | DAG Parsing | Parses DAG files and updates metadata database |
| **Triggerer** | Async Tasks | Handles deferrable operators (async sensors) |

### **Optional Components**

| Component | Purpose | When to Use |
|-----------|---------|-------------|
| **Redis** | Message Broker | Required for CeleryExecutor (distributed execution) |
| **Flower** | Celery Monitoring | Monitor Celery workers and tasks |
| **StatsD/Prometheus** | Metrics | Production monitoring and alerting |

### **Architecture Diagram**

```mermaid
graph TB
    subgraph "Airflow Components"
        WebUI[Web Server<br/>Port 8080]
        Scheduler[Scheduler]
        DagProcessor[DAG Processor]
        Executor[Executor]
        Triggerer[Triggerer]
        
        subgraph "Workers"
            Worker1[Worker 1]
            Worker2[Worker 2]
            Worker3[Worker N]
        end
    end
    
    subgraph "Storage"
        DB[("Metadata DB<br/>PostgreSQL")]
        Redis[("Redis<br/>Message Broker")]
        DAGs["dags folder<br/>DAG Files"]
        Logs["logs folder<br/>Task Logs"]
    end
    
    subgraph "External Systems"
        API[APIs]
        Database[(Databases)]
        Cloud[Cloud Storage]
    end
    
    WebUI -->|Query State| DB
    Scheduler -->|Read DAGs| DAGs
    DagProcessor -->|Parse & Register| DAGs
    DagProcessor -->|Update| DB
    Scheduler -->|Check Schedule| DB
    Scheduler -->|Queue Tasks| Executor
    Executor -->|via Redis| Worker1
    Executor -->|via Redis| Worker2
    Executor -->|via Redis| Worker3
    Worker1 -->|Update State| DB
    Worker1 -->|Write| Logs
    Worker1 -->|Connect| API
    Worker1 -->|Connect| Database
    Worker1 -->|Connect| Cloud
    
    style WebUI fill:#4CAF50
    style Scheduler fill:#2196F3
    style DB fill:#FF9800
    style Redis fill:#F44336
```

---

## 🆚 DAG vs Asset

### **DAG (Directed Acyclic Graph)**

**Definition:** A collection of tasks with dependencies, scheduled to run at specific times or intervals.

**Characteristics:**
- **Time-based scheduling** - Runs on a schedule (`@daily`, `@hourly`, cron)
- **Task-centric** - Focuses on what operations to perform
- **Traditional approach** - Available since Airflow 1.x
- **Explicit dependencies** - Use `>>` operator to chain tasks

**Example:**
```python
@dag(schedule="@daily")
def my_etl_pipeline():
    extract_task = extract_data()
    transform_task = transform_data()
    load_task = load_data()
    
    extract_task >> transform_task >> load_task
```

**Use When:**
- You need time-based scheduling
- Tasks are independent of external data changes
- Traditional ETL workflows

---

### **Asset (Airflow 3.0+)**

**Definition:** A data-aware scheduling mechanism where tasks run when specific data becomes available.

**Characteristics:**
- **Data-based scheduling** - Runs when upstream data updates
- **Data-centric** - Focuses on data dependencies
- **New in Airflow 3.0** - Replaces Datasets from 2.x
- **Automatic triggering** - Downstream assets run when upstream assets produce data

**Example:**
```python
@asset(schedule="@daily", uri="https://api.example.com/users")
def user_data(self) -> dict:
    return fetch_users(self.uri)

@asset(schedule=user_data)  # Runs when user_data updates
def user_report(user_data: Asset, context: Context):
    data = context['ti'].xcom_pull(dag_id=user_data.name, ...)
    return generate_report(data)
```

**Use When:**
- Workflows depend on data availability
- Building data pipelines with clear data lineage
- Need automatic triggering based on data updates

---

### **Comparison Table**

| Feature | DAG | Asset |
|---------|-----|-------|
| **Scheduling** | Time-based (`@daily`, cron) | Data-based (when data updates) |
| **Trigger** | Schedule interval | Upstream asset completion |
| **Focus** | Task execution | Data dependencies |
| **Airflow Version** | 1.x, 2.x, 3.x | 3.0+ only |
| **Use Case** | Traditional workflows | Data-aware pipelines |
| **Dependency Type** | Task → Task | Data → Data |
| **Example** | Daily ETL job | Process data when API updates |

---

## 🎓 Must-Know Airflow Concepts

### **1. Tasks**

The basic unit of work in Airflow.

**Types:**
- **Operator-based tasks** - Using pre-built operators
- **TaskFlow tasks** - Using `@task` decorator (modern approach)

**Example:**
```python
# Operator-based
from airflow.operators.python import PythonOperator

task1 = PythonOperator(
    task_id='my_task',
    python_callable=my_function
)

# TaskFlow (recommended)
@task
def my_task():
    return "Hello Airflow"
```

**Key Properties:**
- `task_id` - Unique identifier
- `retries` - Number of retry attempts
- `retry_delay` - Time between retries
- `depends_on_past` - Wait for previous run to succeed

---

### **2. Providers**

Plugin packages that extend Airflow with integrations to external systems.

**Popular Providers:**
- `apache-airflow-providers-amazon` - AWS (S3, Redshift, EMR)
- `apache-airflow-providers-google` - GCP (BigQuery, GCS)
- `apache-airflow-providers-postgres` - PostgreSQL
- `apache-airflow-providers-http` - HTTP/REST APIs
- `apache-airflow-providers-docker` - Docker containers

**Installation:**
```bash
pip install apache-airflow-providers-postgres
```

**Usage:**
```python
from airflow.providers.postgres.operators.postgres import PostgresOperator

create_table = PostgresOperator(
    task_id='create_table',
    postgres_conn_id='my_postgres',
    sql="CREATE TABLE users (...)"
)
```

---

### **3. XCom (Cross-Communication)**

Mechanism for tasks to share data.

**How it works:**
- Tasks return values → automatically pushed to XCom
- Downstream tasks pull values from XCom

**Example:**
```python
@task
def extract():
    return {"user_id": 123, "name": "Alice"}

@task
def transform(data):  # Automatically receives XCom from extract()
    return data["name"].upper()

# Usage
data = extract()
result = transform(data)  # XCom passed automatically
```

**Manual XCom:**
```python
# Push
context['ti'].xcom_push(key='my_key', value='my_value')

# Pull
value = context['ti'].xcom_pull(task_ids='extract_task', key='my_key')
```

**⚠️ Limitations:**
- Stored in metadata database (not for large data!)
- Use external storage (S3, GCS) for large datasets

---

### **4. Sensors**

Special operators that wait for a condition to be true.

**Common Sensors:**
- `HttpSensor` - Wait for HTTP endpoint to return 200
- `FileSensor` - Wait for file to exist
- `TimeSensor` - Wait until specific time
- `ExternalTaskSensor` - Wait for another DAG's task

**Example:**
```python
@task.sensor(poke_interval=30, timeout=3600)
def wait_for_file() -> PokeReturnValue:
    import os
    file_exists = os.path.exists('/tmp/data.csv')
    return PokeReturnValue(is_done=file_exists)
```

**Key Parameters:**
- `poke_interval` - How often to check (seconds)
- `timeout` - Max wait time before failing
- `mode` - `poke` (default) or `reschedule` (free up worker slot)

---

### **5. Hooks**

Interfaces to external systems (databases, APIs, cloud services).

**Purpose:**
- Abstract connection details
- Reusable across operators
- Centralized credential management

**Example:**
```python
from airflow.providers.postgres.hooks.postgres import PostgresHook

@task
def query_database():
    hook = PostgresHook(postgres_conn_id='my_postgres')
    records = hook.get_records("SELECT * FROM users")
    return records
```

**Connection Setup:**
- Configure in Airflow UI: Admin → Connections
- Or via environment variables: `AIRFLOW_CONN_MY_POSTGRES=postgresql://...`

---

### **6. Connections**

Securely store credentials for external systems.

**Setup in UI:**
1. Go to Admin → Connections
2. Click "+" to add new connection
3. Fill in:
   - **Conn Id:** `my_postgres`
   - **Conn Type:** `Postgres`
   - **Host:** `localhost`
   - **Schema:** `airflow`
   - **Login:** `airflow`
   - **Password:** `airflow`
   - **Port:** `5432`

**Usage in Code:**
```python
PostgresHook(postgres_conn_id='my_postgres')
```

---

### **7. Variables**

Global key-value store for configuration.

**Setup:**
- UI: Admin → Variables
- CLI: `airflow variables set my_var my_value`
- Code: `Variable.set("my_var", "my_value")`

**Usage:**
```python
from airflow.models import Variable

api_key = Variable.get("api_key")
config = Variable.get("config", deserialize_json=True)  # For JSON
```

---

### **8. Executors**

Determine how and where tasks run.

| Executor | Use Case | Scalability |
|----------|----------|-------------|
| **SequentialExecutor** | Development/testing | 1 task at a time |
| **LocalExecutor** | Single machine | Multiple tasks (limited by CPU) |
| **CeleryExecutor** | Distributed workers | Highly scalable |
| **KubernetesExecutor** | Dynamic scaling | Auto-scale pods per task |

**Configuration:**
```python
# docker-compose.yaml or airflow.cfg
AIRFLOW__CORE__EXECUTOR: CeleryExecutor
```

---

### **9. Catchup**

Controls whether Airflow runs missed DAG runs.

**Example:**
```python
@dag(
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False  # Don't run for past dates
)
```

**When to use:**
- `catchup=True` - Backfill historical data
- `catchup=False` - Only run from now onwards (common for real-time pipelines)

---

### **10. Task Dependencies**

Define execution order.

**Methods:**
```python
# Bitshift operators (most common)
task1 >> task2 >> task3  # Sequential
task1 >> [task2, task3]  # Parallel after task1
[task1, task2] >> task3  # task3 waits for both

# set_upstream / set_downstream
task2.set_upstream(task1)
task1.set_downstream(task2)

# TaskFlow (implicit via function arguments)
@task
def task1():
    return "data"

@task
def task2(data):  # Automatically depends on task1
    print(data)

result = task1()
task2(result)
```

---

## 🚀 Getting Started

### **Prerequisites**
- Python 3.8+
- Docker & Docker Compose (for this setup)

### **Quick Start**
```bash
# Clone or navigate to project
cd apache-airflow

# Start Airflow
docker compose up

# Access web UI
# URL: http://localhost:8080
# Username: airflow
# Password: airflow
```

### **Project Structure**
```
apache-airflow/
├── dags/              # Your DAG files go here
├── logs/              # Task execution logs
├── plugins/           # Custom plugins
├── config/            # Configuration files
├── docker-compose.yaml
└── README.md
```

---

## 📚 Additional Resources

- **Official Documentation:** https://airflow.apache.org/docs/
- **Airflow 3.0 Release Notes:** https://airflow.apache.org/docs/apache-airflow/stable/release_notes.html
- **Provider Packages:** https://airflow.apache.org/docs/apache-airflow-providers/
- **Community:** https://airflow.apache.org/community/

---

## 💡 Tips for Success

1. **Start Simple** - Begin with basic DAGs before adding complexity
2. **Use TaskFlow API** - Modern `@task` decorator is cleaner than operators
3. **Test Locally** - Use `airflow dags test` before deploying
4. **Monitor Logs** - Check task logs when debugging
5. **Keep Tasks Idempotent** - Tasks should produce same result when re-run
6. **Don't Store Large Data in XCom** - Use external storage instead
7. **Version Control Your DAGs** - Treat DAGs as code (Git)
8. **Use Connections & Variables** - Never hardcode credentials

---

**Happy Orchestrating! 🎵**
