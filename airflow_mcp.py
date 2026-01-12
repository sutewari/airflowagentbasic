import sys
import os
import shutil
import datetime
from fastmcp import FastMCP
from agent import AirflowAgent
from airflow_client import AirflowClient

# Initialize Server
mcp = FastMCP("Airflow Agent")

# Initialize Backend
try:
    # We use the agent for high-level logic (LLM, Analysis)
    # Inject the logger so the agent can print progress to stderr
    def log(msg: str):
        """Helper to write logs to stderr so user sees them without breaking MCP protocol."""
        timestamp = datetime.datetime.now().strftime("%H:%M:%S")
        sys.stderr.write(f"[{timestamp}] [AirflowAgent] {msg}\n")

    agent = AirflowAgent(logger=log)
    # We use the client for direct low-level ops
    client = AirflowClient()
except Exception as e:
    sys.stderr.write(f"Error initializing Airflow components: {e}\n")
    sys.exit(1)

# (log function definition moved up to be used by init)

@mcp.tool()
def list_dags() -> str:
    """List all DAGs in the Airflow instance with their paused status."""
    log("Fetching DAG list...")
    try:
        return agent.list_dags_chat()
    except Exception as e:
        return f"Error listing DAGs: {str(e)}"

@mcp.tool()
def get_dag_stats() -> str:
    """Get run statistics (count, success/failure) for all DAGs."""
    log("Gathering DAG statistics...")
    return agent.get_dag_statistics()

@mcp.tool()
def debug_config() -> str:
    """Return the current configuration seen by the agent (for debugging authentication)."""
    try:
        c = agent.client
        return (f"URL: {c.url}\n"
                f"User: {c.user}\n"
                f"Password (First 3): {c.password[:3]}...\n"
                f"Password (Last 3): ...{c.password[-3:]}\n"
                f"Password Length: {len(c.password)}\n"
                f"Token Acquired: {bool(c.token)}")
    except Exception as e:
        return f"Error reading config: {e}"

@mcp.tool()
def trace_authentication() -> str:
    """Explicitly test authentication and return FULL failure details (status, body)."""
    import requests
    c = agent.client
    try:
        url = f"{c.url}/auth/token"
        log(f"Testing auth against: {url}")
        res = requests.post(
            url, 
            data={"username": c.user, "password": c.password},
            timeout=10
        )
        return (f"Status: {res.status_code}\n"
                f"Body: {res.text[:500]}\n"
                f"User: {c.user}\n"
                f"PassLen: {len(c.password)}")
    except Exception as e:
        return f"CRITICAL REQUEST ERROR: {e}"

@mcp.tool()
def investigate_run(dag_run_id: str, dag_id: str = None) -> str:
    """
    Investigate a specific DAG run. Auto-detects failed tasks, analyzes logs, 
    and checks source code to propose a fix.
    
    Args:
        dag_run_id: The Run ID to investigate (e.g., 'manual__2024-01-01...')
        dag_id: (Optional) The DAG ID. If not provided, it might be harder to find, but usually required.
    """
    log(f"Investigating Run {dag_run_id} for DAG {dag_id}...")
    
    if not dag_id:
        return "Please provide the DAG ID along with the Run ID."

    # Using the agent's advanced analysis (which includes source code reading)
    # Passing None as task_id triggers the auto-detection logic we added to agent.py
    analysis = agent.analyze_logs(dag_id, dag_run_id, task_id=None)
    
    log("Analysis complete.")
    return analysis

@mcp.tool()
def apply_dag_fix(dag_id: str, file_path: str, new_content: str) -> str:
    """
    Apply a fix to a local DAG file. BACKUPS the file first.
    
    Args:
        dag_id: The DAG ID (for logging/verification).
        file_path: Absolute path to the local DAG file (returned by investigate_run).
        new_content: The complete new content for the file.
    """
    log(f"Request to apply fix for {dag_id} at {file_path}")
    
    if not os.path.exists(file_path):
        return f"Error: File not found at {file_path}"
    
    # Safety Check: Is it in the DAGs folder?
    # Adjust this check if your DAGs are elsewhere, but usually good practice.
    if "airflow_dags" not in file_path and "dags" not in file_path:
        log(f"Warning: File {file_path} seems outside standard DAG dirs.")
    
    # Create Backup
    backup_path = f"{file_path}.bak.{datetime.datetime.now().strftime('%Y%m%d%H%M%S')}"
    try:
        shutil.copy2(file_path, backup_path)
        log(f"Backup created at {backup_path}")
    except Exception as e:
        return f"Failed to create backup: {e}. Aborting fix."
    
    # Write New Content
    try:
        with open(file_path, 'w', encoding='utf-8') as f:
            f.write(new_content)
        log("File updated successfully.")
        return f"Fix applied to {file_path}. Backup saved at {backup_path}. Please wait for Airflow to parse the change."
    except Exception as e:
        return f"Failed to write file: {e}"

@mcp.tool()
def trigger_dag(dag_id: str) -> str:
    """Trigger a new run for a DAG."""
    log(f"Triggering {dag_id}...")
    return agent.trigger_dag_chat(dag_id)

@mcp.tool()
def retry_task(dag_id: str, dag_run_id: str, task_id: str) -> str:
    """Retry (clear) a specific task instance."""
    log(f"Retrying task {task_id} in {dag_id}...")
    return agent.retry_task(dag_id, dag_run_id, task_id)

@mcp.tool()
def unpause_dag(dag_id: str) -> str:
    """Unpause (activate) a DAG so it can be scheduled or triggered."""
    log(f"Unpausing DAG {dag_id}...")
    try:
        agent.client.unpause_dag(dag_id)
        return f"DAG {dag_id} unpaused successfully."
    except Exception as e:
        return f"Error unpausing DAG: {e}"

if __name__ == "__main__":
    # fastmcp uses 'mcp.run()' to start the server (usually via stdio)
    mcp.run()
