"""Génère live.html à partir de live_modele.html + le VRAI fichier live.py.
Dans le modèle, {{CODE 64-73 hl=66,67}} est remplacé par les lignes 64 à 73 de live.py (numérotées « n|code »).
Relancer après chaque modification de live.py :  python bluesky_project/docs/site/_gen/gen_live.py"""
import html, re
from pathlib import Path

ICI = Path(__file__).parent
SRC = (ICI / "../../../consumers/dashboard/live.py").resolve().read_text().split("\n")

def code(m):
    a, b = map(int, m.group(1).split("-"))
    hl = m.group(2) or ""
    lignes = "\n".join(f"{n}|{html.escape(SRC[n - 1])}" for n in range(a, b + 1))
    return f'<pre class="json code-l code-api" data-hl="{hl}">{lignes}</pre>'

modele = (ICI / "live_modele.html").read_text()
sortie = re.sub(r"\{\{CODE (\d+-\d+)(?: hl=([\d,]+))?\}\}", code, modele)
(ICI.parent / "live.html").write_text(sortie)
print("live.html généré :", sortie.count('code-api" data-hl'), "extraits")
