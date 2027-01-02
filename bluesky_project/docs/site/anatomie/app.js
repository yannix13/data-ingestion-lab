/* La page : menu déroulant, boutons, mesures, boucle d'animation. Une figure = une adresse : anatomie.html#topic */
(() => {
  const { Scene, figures, esc } = window.Anatomie, $ = (id) => document.getElementById(id);
  document.head.insertAdjacentHTML('afterbegin', `<style>${window.ISO_KIT.ISO_CSS}</style>`);
  const calme = matchMedia('(prefers-reduced-motion: reduce)').matches;
  let fig, scene, etat, boutons = [], pause = calme, vitesse = 1, avant = 0, dernierTexte = 0;

  $('choix').innerHTML = figures.map((f, i) => `<option value="${f.id}">${i + 1}. ${esc(f.titre)}</option>`).join('');
  $('choix').onchange = (e) => { location.hash = e.target.value; };
  const voisin = (d) => { location.hash = figures[(figures.indexOf(fig) + d + figures.length) % figures.length].id; };
  $('prec').onclick = () => voisin(-1); $('suiv').onclick = () => voisin(1);

  function charger() {
    fig = figures.find((f) => f.id === location.hash.slice(1)) || figures[0];
    scene = new Scene(fig.scene); fig.dessiner(scene);
    scene.monter($('scene'), fig.titre + '. ' + fig.accroche);
    etat = fig.simuler(scene);
    $('choix').value = fig.id; $('titre').textContent = fig.titre; $('accroche').innerHTML = fig.accroche; $('echelle').textContent = fig.echelle;
    document.title = fig.titre + ' · Anatomie · Bluesky × Kafka';
    $('pieces').innerHTML = fig.pieces.map(([o, v]) => `<tr><td>${o}</td><td>${v}</td></tr>`).join('');
    $('essais').innerHTML = fig.essais.map((t) => `<li>${t}</li>`).join('');
    document.querySelectorAll('.dd-menu a').forEach((a) => a.classList.toggle('actif', a.getAttribute('href') === 'anatomie.html#' + fig.id));
    vitesse = 1; $('cmd').innerHTML = '';
    boutons = [...(etat.boutons || []), null,
      { t: () => (pause ? 'Lecture' : 'Pause'), f: () => { pause = !pause; } },
      ...(fig.vitesses || [1, 4]).map((v) => ({ t: () => '×' + v, on: () => vitesse === v, f: () => { vitesse = v; } })),
      { t: () => 'Recommencer', f: charger }];
    for (const b of boutons) {
      if (!b) { $('cmd').insertAdjacentHTML('beforeend', '<span class="sep"></span>'); continue; }
      if (b.champ) {
        const l = document.createElement('label'); l.innerHTML = `${esc(b.champ)} <input value="${esc(b.valeur)}" spellcheck="false">`;
        l.lastElementChild.oninput = (e) => { b.f(e.target.value); textes(); }; $('cmd').append(l); continue;
      }
      b.el = document.createElement('button'); b.el.className = 'anat-btn'; b.el.type = 'button';
      b.el.onclick = () => { b.f(); if (fig) { etat.peindre(); textes(); } }; $('cmd').append(b.el);
    }
    if (calme) for (let i = 0; i < 360; i++) etat.pas(1 / 60);
    etat.peindre(); textes();
  }
  function textes() {
    for (const b of boutons) if (b?.el) {
      const t = b.t(); if (b.el.textContent !== t) b.el.textContent = t;
      if (b.on) b.el.setAttribute('aria-pressed', !!b.on()); if (b.non) b.el.disabled = !!b.non();
    }
    const m = etat.mesures().map(([k, v]) => `<div><dt>${esc(k)}</dt><dd>${esc(v)}</dd></div>`).join('');
    if ($('mesures').m !== m) $('mesures').innerHTML = $('mesures').m = m;
    const i = etat.info(); if ($('info').textContent !== i) $('info').textContent = i;
  }
  function image(t) {
    const dt = Math.min((t - avant) / 1000, 0.05); avant = t;
    if (!pause) {
      for (let i = 0; i < vitesse; i++) etat.pas(dt);                  // ×20 = 20 petits pas, pas un grand
      etat.peindre();
      if (t - dernierTexte > 150) { dernierTexte = t; textes(); }
    }
    requestAnimationFrame(image);
  }
  const suivre = (e) => { const g = e.target.closest?.('[data-va]'); if (g && (e.type === 'click' || e.key === 'Enter')) location.hash = g.dataset.va; };
  $('scene').addEventListener('click', suivre); $('scene').addEventListener('keydown', suivre);
  addEventListener('hashchange', () => { charger(); scrollTo(0, 0); });
  charger(); requestAnimationFrame(image);
})();
