import pandas as pd
import os

class KnowledgeBase:
    def __init__(self, file_path='knowledge_base.csv'):
        self.file_path = file_path
        if not os.path.exists(self.file_path):
            self.df = pd.DataFrame(columns=['error_pattern', 'root_cause', 'resolution_steps'])
            self.save()
        else:
            self.df = pd.read_csv(self.file_path)

    def search(self, log_content):
        """Search for matches in the KB based on log content."""
        matches = []
        for index, row in self.df.iterrows():
            if row['error_pattern'].lower() in log_content.lower():
                matches.append(row.to_dict())
        return matches

    def add_entry(self, error_pattern, root_cause, resolution_steps):
        """Add a new entry to the KB."""
        new_row = {
            'error_pattern': error_pattern,
            'root_cause': root_cause,
            'resolution_steps': resolution_steps
        }
        self.df = pd.concat([self.df, pd.DataFrame([new_row])], ignore_index=True)
        self.save()

    def save(self):
        self.df.to_csv(self.file_path, index=False)

if __name__ == "__main__":
    kb = KnowledgeBase()
    print("KB Loaded with entries:", len(kb.df))
    print(kb.search("Connection refused to postgres"))
