# Airflow AI Agent & MCP Server 🚀

An intelligent agent that interacts with Apache Airflow 3.x to manage DAGs, analyze logs, and fix failures automatically. It can be used as a standalone CLI tool or as a **Model Context Protocol (MCP)** server for clients like Claude Desktop.

## Features ✨

*   **MCP Server**: specialized tools for Claude to interact with Airflow.
*   **Auto-Triage**: `investigate_run` auto-detects failed tasks, fetches logs, and uses LLM (Llama 3.2 via Ollama) to diagnose root causes.
*   **Auto-Fix**: `apply_dag_fix` can apply code patches to local DAG files (with automatic backups).
*   **DAG Management**: List, Trigger, Pause/Unpause DAGs, and get run statistics.
*   **Knowledge Base**: Learns from past errors to provide better suggestions over time.

## Prerequisites 📋

*   Python 3.10+
*   Apache Airflow 3.x (running locally via Docker recommended)
*   Ollama (running `llama3.2` model)

## Installation 🛠️

1.  **Clone the repository**:
    ```bash
    git clone <repository-url>
    cd airflowagentbasic
    ```

2.  **Install dependencies**:
    ```bash
    pip install -r requirements.txt
    ```

## Configuration ⚙️

1.  **Environment Setup**:
    Copy the template file to create your local configuration:
    ```bash
    cp .env_template .env
    # OR on Windows Command Prompt:
    # copy .env_template .env
    ```

2.  **Edit `.env`**:
    Open `.env` and fill in your Airflow credentials:
    ```ini
    AIRFLOW_URL=http://localhost:8080
    AIRFLOW_USER=admin
    AIRFLOW_PASSWORD=your_actual_password  <-- UPDATE THIS!
    OLLAMA_HOST=http://localhost:11434
    LLM_MODEL=llama3.2
    ```

## Usage 🎮

### 1. As an MCP Server (with Claude Desktop)

This is the recommended way to use the agent.

1.  **Configure Claude Desktop**:
    Edit your `%APPDATA%\Claude\claude_desktop_config.json` (Windows) or `~/Library/Application Support/Claude/claude_desktop_config.json` (Mac):

    ```json
    {
      "mcpServers": {
        "airflow-agent": {
          "command": "python", 
          "args": ["C:\\path\\to\\airflowagentbasic\\airflow_mcp.py"],
          "env": {
            "PYTHONPATH": "C:\\path\\to\\airflowagentbasic",
            "AIRFLOW_URL": "http://localhost:8080",
            "AIRFLOW_USER": "admin",
            "AIRFLOW_PASSWORD": "your_password"
          }
        }
      }
    }
    ```
    *Note: Use the full path to your python executable if necessary.*

2.  **Restart Claude Desktop**.

3.  **Ask Claude**:
    *   "List my active DAGs."
    *   "Trigger the 'weather_api_to_kafka' DAG."
    *   "Investigate the failed run definition for DAG 'etl_pipeline'."

### 2. Standalone CLI

You can also chat with the agent directly in your terminal:

```bash
python main.py
```

## Available Tools 🧰

| Tool Name | Description |
| :--- | :--- |
| `list_dags` | List all DAGs with their paused status. |
| `investigate_run` | Analyze a failed run, check logs, and suggest fixes. |
| `apply_dag_fix` | Apply a code fix to a local DAG file (creates .bak backup). |
| `trigger_dag` | Trigger a new run of a DAG. |
| `unpause_dag` | Unpause a DAG. |
| `get_dag_stats` | Get run success/failure statistics. |
| `retry_task` | Clear/Retry a specific task instance. |

## Development 🐛

*   **Logs**: The MCP server writes detailed logs to `stderr`, which are visible in the Claude Desktop logs console.
*   **Debugging**: Use the `debug_config` or `trace_authentication` tools via MCP to diagnose connection issues.
