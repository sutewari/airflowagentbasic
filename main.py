import sys
from agent import AirflowAgent

def main():
    agent = AirflowAgent()
    print("Welcome to the Airflow Chat Agent!")
    print("You can list DAGs, run DAGs, or ask me to analyze logs.")
    print("Type 'exit' to quit.")
    print("-" * 30)

    while True:
        try:
            user_input = input("User: ")
            if user_input.lower() in ["exit", "quit", "bye"]:
                print("Goodbye!")
                break
            
            if not user_input.strip():
                continue

            # Process through agent
            response = agent.handle_natural_language(user_input)
            print(f"Agent: {response}\n")
            
        except KeyboardInterrupt:
            break
        except Exception as e:
            print(f"Error: {str(e)}")

if __name__ == "__main__":
    main()
