import os
import sys
import requests
import datetime
from requests.auth import HTTPBasicAuth
from dotenv import load_dotenv

# Ensure we load .env from the script's directory, regardless of where it's run from
script_dir = os.path.dirname(os.path.abspath(__file__))
env_path = os.path.join(script_dir, ".env")
load_dotenv(env_path)

class AirflowClient:
    def __init__(self):
        # Defensive coding: handle missing env vars gracefully to prevent crashes
        airflow_url = os.getenv("AIRFLOW_URL")
        if not airflow_url:
            sys.stderr.write("ERROR: AIRFLOW_URL not found in environment.\n")
            self.url = "http://localhost:8080" # Default fallback
        else:
            self.url = airflow_url.rstrip("/")

        # Support both AIRFLOW_USER and AIRFLOW_USERNAME (common config confusion)
        user_raw = os.getenv("AIRFLOW_USER") or os.getenv("AIRFLOW_USERNAME") or "admin"
        self.user = user_raw.strip()
        
        pass_raw = os.getenv("AIRFLOW_PASSWORD", "admin")
        self.password = pass_raw.strip()
        
        self.base_api_url = f"{self.url}/api/v2"
        self.token = None
        
        sys.stderr.write(f"DEBUG: init client. URL={self.url}, User={self.user}\n")
        
        # Don't crash in init if auth fails, just log it
        try:
             self._authenticate()
        except Exception as e:
             sys.stderr.write(f"Warning: Initial authentication failed: {e}\n")

    def _authenticate(self):
        """Authenticate and get a Bearer token (Airflow 3/FastAPI style)."""
        try:
            # First try the Airflow 3 token endpoint
            response = requests.post(
                f"{self.url}/auth/token",
                data={"username": self.user, "password": self.password},
                timeout=5
            )
            if response.status_code == 201:
                self.token = response.json().get("access_token")
                sys.stderr.write(f"DEBUG: Token acquired successfully. Length: {len(self.token)}\n")
                return
            else:
                sys.stderr.write(f"DEBUG: Token auth failed locally. Status: {response.status_code}, Body: {response.text}\n")
            
            # But the user is on Airflow 3, so we focus on token
        except Exception as e:
            sys.stderr.write(f"Authentication error during request: {e}\n")

    def _get_headers(self):
        headers = {"Accept": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        return headers

    def _make_request(self, method, endpoint, **kwargs):
        full_url = f"{self.base_api_url}/{endpoint.lstrip('/')}"
        
        # If token is missing, try Basic Auth as a last resort fallback
        if not self.token:
            kwargs["auth"] = HTTPBasicAuth(self.user, self.password)
        else:
            kwargs["headers"] = {**self._get_headers(), **kwargs.get("headers", {})}

        response = requests.request(method, full_url, **kwargs)
        
        # If we get a 401 and we have a token, maybe it expired?
        if response.status_code == 401 and self.token:
            self._authenticate()
            if self.token:
                 kwargs["headers"] = {**self._get_headers(), **kwargs.get("headers", {})}
                 response = requests.request(method, full_url, **kwargs)
        
        response.raise_for_status()
        return response

    def list_dags(self):
        """List all DAGs in Airflow."""
        response = self._make_request("GET", "/dags")
        return response.json().get("dags", [])

    def trigger_dag(self, dag_id, conf=None):
        """Trigger a DAG run."""
        # Airflow 3.x strictness: requires logical_date in body for some configurations
        # We auto-generate a unique one to ensure it runs.
        payload = {
            "logical_date": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "conf": conf or {}
        }
        response = self._make_request("POST", f"/dags/{dag_id}/dagRuns", json=payload)
        return response.json()

    def get_dag_runs(self, dag_id, limit=5):
        """Get the latest DAG runs for a DAG."""
        response = self._make_request("GET", f"/dags/{dag_id}/dagRuns", params={"order_by": "-logical_date", "limit": limit})
        return response.json().get("dag_runs", [])

    def get_task_instances(self, dag_id, dag_run_id):
        """Get task instances for a specific DAG run."""
        response = self._make_request("GET", f"/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances")
        return response.json().get("task_instances", [])

    def get_log(self, dag_id, dag_run_id, task_id, try_number=1):
        """Get logs for a specific task instance."""
        try:
            response = self._make_request(
                "GET", 
                f"/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{try_number}",
                headers={"Accept": "text/plain"}
            )
            return response.text
        except:
             # Try without the explicit Accept header
             response = self._make_request(
                "GET", 
                f"/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{try_number}"
            )
             return response.text

    def clear_task_instance(self, dag_id, dag_run_id, task_id):
        """Clear (retry) a task instance."""
        payload = {
            "dry_run": False,
            "task_ids": [task_id],
            "dag_run_id": dag_run_id,
            "include_upstream": False,
            "include_downstream": False,
            "include_future": False,
            "include_past": False,
        }
        response = self._make_request("POST", f"/dags/{dag_id}/clearTaskInstances", json=payload)
        return response.json()

    def get_dag_details(self, dag_id):
        """Get details of a specific DAG (including fileloc)."""
        response = self._make_request("GET", f"/dags/{dag_id}")
        return response.json()

    def unpause_dag(self, dag_id):
        """Unpause (activate) a DAG."""
        response = self._make_request("PATCH", f"/dags/{dag_id}", json={"is_paused": False})
        return response.json()

    def get_dag_source_local(self, fileloc):
        """Read the DAG source code from the local filesystem based on Docker path."""
        # Mapping: /opt/airflow/dags -> C:\Users\shaur\software\airflow\airflow_dags
        if not fileloc:
            return None
            
        docker_prefix = "/opt/airflow/dags"
        local_prefix = r"C:\Users\shaur\software\airflow\airflow_dags"
        
        if fileloc.startswith(docker_prefix):
            relative_path = fileloc[len(docker_prefix):].lstrip("/")
            local_path = os.path.join(local_prefix, relative_path)
            
            try:
                with open(local_path, "r") as f:
                    return f.read()
            except Exception as e:
                return f"Error reading local file {local_path}: {e}"
        return f"File path {fileloc} is not in the expected DAGs directory."

if __name__ == "__main__":
    # Quick test if run directly
    client = AirflowClient()
    try:
        dags = client.list_dags()
        print(f"Found {len(dags)} DAGs")
        for dag in dags:
            print(f"- {dag['dag_id']}")
    except Exception as e:
        print(f"Error connecting to Airflow: {e}")
