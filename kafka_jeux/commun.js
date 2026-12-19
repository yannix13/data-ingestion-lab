/* Outils communs aux mini-jeux : mémoire du navigateur, échappement HTML, défis. */

// localStorage peut être bloqué (navigation privée…) : on ne plante jamais pour ça.
function lire(cle, defaut) {
  try { const v = localStorage.getItem(cle); return v === null ? defaut : JSON.parse(v); }
  catch (e) { return defaut; }
}
function ecrire(cle, valeur) {
  try { localStorage.setItem(cle, JSON.stringify(valeur)); } catch (e) { /* pas de mémoire, tant pis */ }
}
function esc(s) {
  return String(s).replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
}
// `code` → <code>, **gras** → <strong>, après échappement
function md(s) {
  return esc(s).replace(/`([^`]+)`/g, "<code>$1</code>").replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>");
}
const $ = id => document.getElementById(id);

/* Défis d'un jeu.
   cle   : clé localStorage (ex. "kj.crash"), lue aussi par l'accueil pour afficher « 2 / 5 défis »
   liste : [{ id, texte }]
   el    : élément où afficher la liste
   Renvoie { reussir(id) } : marque un défi comme réussi (une seule fois) et réaffiche. */
function creerDefis(cle, liste, el) {
  const faits = new Set(lire(cle, []));
  function rendre() {
    el.innerHTML = `<div class="defis">${liste.map(d => `
      <div class="defi ${faits.has(d.id) ? "reussi" : ""}">
        <span class="ico">${faits.has(d.id) ? "✅" : "⬜"}</span><span>${md(d.texte)}</span>
      </div>`).join("")}</div>
      <p class="muted" style="font-size:.82rem;margin:8px 0 0">${faits.size} / ${liste.length} défis réussis
      ${faits.size ? `· <a href="#" id="${cle}-reset">remettre à zéro</a>` : ""}</p>`;
    const r = document.getElementById(cle + "-reset");
    if (r) r.onclick = e => { e.preventDefault(); faits.clear(); ecrire(cle, []); rendre(); };
  }
  rendre();
  return {
    reussir(id) {
      if (faits.has(id)) return false;
      faits.add(id); ecrire(cle, [...faits]); rendre();
      return true;
    },
  };
}
