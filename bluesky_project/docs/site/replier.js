// Rend chaque grande partie (h2 dans <main class="page">) repliable : clic sur le titre = replier / déplier.
// Usage : <script src="replier.js"></script> juste avant </body>.
(function () {
  const main = document.querySelector("main.page");
  if (!main) return;
  const titres = [...main.querySelectorAll(":scope > h2")];
  titres.forEach(h2 => {
    const corps = document.createElement("div");
    corps.className = "partie-corps";
    let n = h2.nextSibling;
    while (n && !(n.nodeType === 1 && n.tagName === "H2")) {
      const suivant = n.nextSibling;
      corps.appendChild(n);
      n = suivant;
    }
    h2.after(corps);
    h2.classList.add("partie-titre");
    h2.insertAdjacentHTML("beforeend", '<span class="chevron">▾</span>');
    h2.addEventListener("click", e => {
      if (e.target.closest("a")) return;
      h2.classList.toggle("replie");
    });
  });
  // Boutons « tout replier / tout déplier » au-dessus de la première partie
  if (titres.length > 1) {
    const barre = document.createElement("div");
    barre.className = "barre-replier";
    barre.innerHTML = '<button data-a="1">▸ Tout replier</button><button data-a="0">▾ Tout déplier</button>';
    barre.addEventListener("click", e => {
      const b = e.target.closest("button"); if (!b) return;
      titres.forEach(h => h.classList.toggle("replie", b.dataset.a === "1"));
    });
    titres[0].before(barre);
  }
  // Un lien vers #ancre ouvre la partie qui la contient
  function ouvrirAncre() {
    const cible = location.hash && document.querySelector(location.hash);
    if (!cible) return;
    const h = cible.classList.contains("partie-titre") ? cible : cible.closest(".partie-corps")?.previousElementSibling;
    if (h) h.classList.remove("replie");
  }
  window.addEventListener("hashchange", ouvrirAncre);
  ouvrirAncre();
})();
