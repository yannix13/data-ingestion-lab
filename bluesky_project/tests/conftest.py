import os
import tempfile

# Avant d'importer nos scripts : les tests n'écrivent pas dans les vrais logs
os.environ["VEILLE_LOGS"] = os.path.join(tempfile.mkdtemp(), "logs.jsonl")
