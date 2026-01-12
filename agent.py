import os
import json
import ollama
from dotenv import load_dotenv
from airflow_client import AirflowClient
from knowledge_base import KnowledgeBase

# Ensure we load .env from the script's directory, regardless of where it's run from
script_dir = os.path.dirname(os.path.abspath(__file__))
env_path = os.path.join(script_dir, ".env")
load_dotenv(env_path)

class AirflowAgent:
    def __init__(self, logger=None):
        self.client = AirflowClient()
        self.kb = KnowledgeBase()
        self.model = os.getenv("LLM_MODEL", "llama3.2")
        self.ollama_host = os.getenv("OLLAMA_HOST", "http://localhost:11434")
        self.logger = logger or (lambda x: None) # Default to no-op if no logger provided
        
        # Configure ollama client if needed (though the 'ollama' package usually uses defaults or env)
        # os.environ['OLLAMA_HOST'] = self.ollama_host

    def log(self, message):
        """Internal helper to use the injected logger."""
        if self.logger:
            self.logger(message)

    def chat_with_llm(self, prompt, system_prompt="You are a helpful Airflow Assistant."):
        self.log(f"🧠 Thinking with {self.model}...")
        response = ollama.chat(model=self.model, messages=[
            {'role': 'system', 'content': system_prompt},
            {'role': 'user', 'content': prompt},
        ])
        return response['message']['content']

    def analyze_logs(self, dag_id, dag_run_id, task_id=None):
        # 0. Auto-detect failed task if not provided
        if not task_id:
            try:
                self.log(f"🔎 Auto-detecting failed task for run {dag_run_id}...")
                tis = self.client.get_task_instances(dag_id, dag_run_id)
                failed_tis = [t for t in tis if t['state'] == 'failed']
                if not failed_tis:
                    return f"No failed tasks found for DAG run {dag_run_id}."
                # Pick the first one for now
                task_id = failed_tis[0]['task_id']
                self.log(f"🎯 Found failed task: {task_id}")
            except Exception as e:
                return f"Error retrieving task instances: {e}"

        self.log(f"📥 Fetching logs for {task_id}...")
        logs = self.client.get_log(dag_id, dag_run_id, task_id)
        
        # 1. Check Knowledge Base
        self.log("📚 Checking Knowledge Base...")
        kb_matches = self.kb.search(logs)
        kb_context = ""
        if kb_matches:
            kb_context = "\nPotential matches found in Knowledge Base:\n" + json.dumps(kb_matches, indent=2)

        # 2. Get DAG Source Code (Context for Fix)
        dag_code = ""
        try:
            self.log(f"📜 Reading source code for DAG {dag_id}...")
            details = self.client.get_dag_details(dag_id)
            fileloc = details.get('fileloc')
            source = self.client.get_dag_source_local(fileloc)
            if source:
                dag_code = f"\nDAG SOURCE CODE:\n{source[:5000]} # Truncated if too long\n"
        except Exception as e:
            self.log(f"Warning: Could not fetch DAG source: {e}")

        # 3. Ask LLM for root cause and fix
        prompt = f"""
        You are an expert Airflow Engineer. Analyze the failure and provide a fix.
        
        DAG: {dag_id}
        Task: {task_id}
        
        {kb_context}
        
        LOGS:
        {logs[-3000:]} 

        {dag_code}
        
        Output MUST be valid JSON with keys:
        - "root_cause": Brief explanation of why it failed.
        - "suggested_fix": Detailed description of the fix or the actual python code snippet to replace.
        - "file_path": The path to the DAG file if found (from source code header or known context), else null.
        
        Do not output markdown formatting around the JSON.
        """
        
        response = self.chat_with_llm(prompt, system_prompt="You are an expert DevOps engineer. Return only JSON.")
        
        # Parse output for cleaner display
        try:
            # Clean potential markdown wrappers
            cleaned = response.strip()
            if cleaned.startswith("```json"): cleaned = cleaned[7:-3]
            if cleaned.startswith("```"): cleaned = cleaned[3:-3]
            
            data = json.loads(cleaned)
            return (
                f"**Root Cause**: {data.get('root_cause')}\n\n"
                f"**Suggested Fix**:\n```python\n{data.get('suggested_fix')}\n```"
            )
        except:
             # Fallback if raw text
             return response

    def list_dags_chat(self):
        try:
            dags = self.client.list_dags()
            if not dags:
                return "The connection is working, but I found 0 DAGs in your Airflow instance."
            dag_list = "\n".join([f"- {d['dag_id']} (Paused: {d['is_paused']})" for d in dags])
            return f"Connection successful! Here are the DAGs available:\n{dag_list}"
        except Exception as e:
            raise e

    def test_connection_chat(self):
        try:
            self.client.list_dags()
            return "✅ Connection to Airflow API is successful!"
        except Exception as e:
            if "401" in str(e):
                return "❌ Connection failed: Unauthorized (401). Please check your .env credentials and ensure Basic Auth is enabled in Airflow."
            return f"❌ Connection failed: {str(e)}"

    def trigger_dag_chat(self, dag_id):
        try:
            res = self.client.trigger_dag(dag_id)
            return f"Successfully triggered DAG: {dag_id}. Run ID: {res.get('dag_run_id')}"
        except Exception as e:
            return f"Failed to trigger DAG {dag_id}: {str(e)}"

    def retry_task(self, dag_id, dag_run_id, task_id):
        try:
            res = self.client.clear_task_instance(dag_id, dag_run_id, task_id)
            return f"Successfully cleared/retried task '{task_id}' in DAG '{dag_id}'. Response: {res}"
        except Exception as e:
            return f"Failed to retry task: {str(e)}"

    def get_dag_statistics(self):
        """Fetch stats for all DAGs to answer reporting questions."""
        try:
            dags = self.client.list_dags()
            report_lines = []
            
            for dag in dags:
                dag_id = dag['dag_id']
                # Get last 20 runs
                runs = self.client.get_dag_runs(dag_id, limit=20)
                
                if not runs:
                    report_lines.append(f"DAG: {dag_id} | Status: {dag['is_paused'] and 'Paused' or 'Active'} | No runs found.")
                    continue

                durations = []
                success_count = 0
                failed_count = 0
                
                for r in runs:
                    if r['state'] == 'success':
                        success_count += 1
                    elif r['state'] == 'failed':
                        failed_count += 1
                        
                    # Calculate duration
                    start = r.get('start_date')
                    end = r.get('end_date')
                    if start and end:
                        # Simple string calc might be hard, but usually these are ISO strings. 
                        # For simplicity, we might just pass the raw dates to LLM or try to parse
                        pass 
                        # actually, letting LLM parse dates from JSON is safer than importing datetime here if we want to avoid clutter,
                        # but calculating max duration programmatically is better.
                        
                # Let's just dump the raw run data summary for the LLM to analyze, it's smarter.
                # But we should at least limit the size.
                
                run_summaries = []
                for r in runs:
                    run_summaries.append(f"RunID: {r['dag_run_id']}, State: {r['state']}, Start: {r['start_date']}, End: {r['end_date']}")
                
                report_lines.append(f"DAG: {dag_id} | Runs: {len(runs)} fetched")
                report_lines.append("\n".join(run_summaries))
                report_lines.append("---")

            return "\n".join(report_lines)
            
        except Exception as e:
            return f"Error gathering statistics: {str(e)}"

    def handle_natural_language(self, user_input):
        """
        Use LLM to extract intent and parameters from user input.
        """
        system_prompt = """
        You are an Airflow Agent dispatcher. Extract the intent and parameters.
        Respond with a JSON object ONLY:
        {"intent": "LIST_DAGS" | "RUN_DAG" | "ANALYZE_LOGS" | "RETRY_TASK" | "TEST_CONNECTION" | "DAG_REPORT" | "CHAT", "params": {"dag_id": "...", "dag_run_id": "...", "task_id": "..."}}
        
        Important:
        - If the user asks for "stats", "history", "who run the most", "max time", "failed runs", use "intent": "DAG_REPORT".
        - Only use "LIST_DAGS" if the user simply wants to see the names/list of DAGs.
        - "TEST_CONNECTION" is for connectivity checks.
        - Use "CHAT" for greetings or if no specific Airflow action is needed.
        """
        
        try:
            intent_json = self.chat_with_llm(user_input, system_prompt=system_prompt)
            # Clean JSON from LLM output (strip markdown if any)
            cleaned_json = intent_json.strip()
            if cleaned_json.startswith("```json"):
                cleaned_json = cleaned_json[7:-3].strip()
            elif cleaned_json.startswith("```"):
                cleaned_json = cleaned_json[3:-3].strip()
            
            # Simple check if LLM returned JSON
            if not (cleaned_json.startswith("{") and cleaned_json.endswith("}")):
                return self.chat_with_llm(user_input)

            data = json.loads(cleaned_json)
            intent = data.get("intent")
            params = data.get("params", {})
            
            if intent == "LIST_DAGS":
                return self.list_dags_chat()
            elif intent == "TEST_CONNECTION":
                return self.test_connection_chat()
            elif intent == "DAG_REPORT":
                # 1. Gather raw stats
                stats_context = self.get_dag_statistics()
                # 2. Ask LLM to answer the user's specific question using the stats
                prompt = f"User Question: {user_input}\n\nAirflow Data:\n{stats_context}\n\nPlease parse the data and answer the user's question accurately."
                return self.chat_with_llm(prompt)
            elif intent == "RUN_DAG":
                dag_id = params.get("dag_id")
                if dag_id and dag_id != "MISSING":
                    return self.trigger_dag_chat(dag_id)
                return "Please tell me which DAG you want to run."
            elif intent == "ANALYZE_LOGS":
                dag_id = params.get("dag_id")
                run_id = params.get("dag_run_id")
                task_id = params.get("task_id")
                if all(id and id != "MISSING" for id in [dag_id, run_id]) and (task_id == "MISSING" or not task_id):
                    # Auto-detect failed task if task_id is missing
                    return self.analyze_logs(dag_id, run_id, None)
                elif all(id and id != "MISSING" for id in [dag_id, run_id, task_id]):
                    return self.analyze_logs(dag_id, run_id, task_id)
                return f"I need more details to analyze logs (DAG, Run ID). I found: {params}"
            elif intent == "RETRY_TASK":
                dag_id = params.get("dag_id")
                run_id = params.get("dag_run_id")
                task_id = params.get("task_id")
                if all(id and id != "MISSING" for id in [dag_id, run_id, task_id]):
                    return self.retry_task(dag_id, run_id, task_id)
                return "I need the DAG Run ID and Task ID to perform a retry."
            else:
                return self.chat_with_llm(user_input)
        except Exception as e:
            if "401" in str(e):
                return "Authentication failed (401). Airflow 3 requires a Bearer token. Please ensure your .env credentials are correct and Airflow is started with Basic Auth enabled for the token exchange."
            return f"I had trouble understanding that command. Error: {str(e)}. Try saying 'list dags' or 'run [dag_name]'."

    def fallback_handler(self, user_input):
        # ... logic moved to handle_natural_language ...
        return self.chat_with_llm(user_input)

if __name__ == "__main__":
    agent = AirflowAgent()
    print(agent.handle_natural_language("list my dags"))
