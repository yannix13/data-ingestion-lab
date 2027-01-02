/* Le moteur commun aux figures : une scène isométrique, des pièces, des étiquettes, des messages qui bougent.
   Repère : x et y au sol, z vers le haut. Ce qui a un grand x + y est plus près de nous, donc dessiné après.
   Une figure s'enregistre avec Anatomie.figure({...}) ; voir fig-*.js. La page est pilotée par app.js. */
window.Anatomie = (() => {
  const K = window.ISO_KIT;
  const PARTITIONS = ['#f97316', '#ec4899', '#0ea5e9', '#10b981', '#8b5cf6', '#eab308'];   // comme le dashboard
  const TAILLE = 9;                                                                        // le côté d'un cube
  const esc = (t) => String(t).replace(/&/g, '&amp;').replace(/</g, '&lt;');
  const n = (v) => Math.round(v).toLocaleString('fr-FR');

  class Scene {
    constructor({ w = 1100, h = 600, azimuth = 58, points, pad = 30, headroom = 0 }) {
      Object.assign(this, { w, h, P: K.fitProjection(points, w, h, { pad, headroom, azimuth }) });
      this.pieces = []; this.etiquettes = []; this.modeles = {}; this.pile = null; this.noeuds = {};
    }
    at(p) { return K.iso(p, this.P); }
    prof(x, y, z = 0) { return K.depthOf([x, y, z], this.P); }

    // ---- ajouter du dessin. Dans un groupe : ordre d'écriture. Hors groupe : trié par profondeur (cle).
    svg(s, cle = 0) { this.pile ? this.pile.push(s) : this.pieces.push({ cle, s }); }
    groupe(cle, f, attrs = '') {
      const avant = this.pile; this.pile = [];
      f(); const s = `<g ${attrs}>${this.pile.join('')}</g>`;
      this.pile = avant; this.svg(s, cle);
    }
    piece(id, cle, f) { this.groupe(cle, f, `data-id="${id}"`); }                          // un groupe que l'on pourra déplacer
    couche(id, cle) { this.svg(`<g data-id="${id}"></g>`, cle); }                          // une couche vide, remplie à chaque image

    // ---- volumes : (x, y) = le centre, z = le dessous
    solide(chemins, { c, ton = 'mid', pli = 'faint', lit = false, cls = '' } = {}) {
      const s = K.solidSvg(chemins, { tone: ton, crease: pli, lit, className: cls });
      this.svg(c ? `<g class="teinte" style="--c:${c}">${s}</g>` : s);
    }
    boite(x, y, z, w, d, h, o = {}) {
      this.solide(K.slabOf({ x: x - w / 2, y: y - d / 2, w, d, r: o.r ?? 1.5 }, z, h, this.P, 4, o.biseau ?? 0.6), o);
    }
    cyl(x, y, z, r, h, o = {}) { this.solide(K.cylinder(x, y, r, z, h, this.P, o.pas ?? 36, o.biseau ?? 0), o); }
    prisme(anneau, z, h, o = {}) { this.solide(K.extrude(anneau, z, h, this.P, { convex: true }), o); }
    trait(a, b, ton = 'lo', cls) { this.svg(K.lineSvg(K.segment(a, b, this.P), { tone: ton, className: cls })); }
    anneau(x, y, r, z, ton = 'lo') { this.svg(K.lineSvg(K.ring(x, y, r, z, this.P, 32), { tone: ton })); }
    vis(pts, r = 1.8) {
      this.svg(K.lineSvg(pts.map(([x, y, z]) => K.ring(x, y, r, z, this.P, 14)).join(''), { tone: 'lo' }));
      this.svg(K.dotsSvg(pts.map((p) => this.at(p)), { size: 0.7 }));
    }
    texteDessus(x, y, z, t, taille = 7, ton = 'mid', ancre = 'middle') {
      this.svg(K.faceTextSvg(K.topMatrix([x, y], z, this.P, 'x'), t, { size: taille, tone: ton, anchor: ancre }));
    }
    texteFace(x, y, z, t, taille = 7, ton = 'mid', ancre = 'middle') {                     // sur la face tournée vers +y
      this.svg(K.faceTextSvg(K.sideMatrix([x, y], z, this.P, 'left'), t, { size: taille, tone: ton, anchor: ancre }));
    }
    ecran(x, y, z, w, h, cls = 'ecran') {                                                  // rectangle peint sur une face +y
      const q = [[x - w / 2, y, z], [x + w / 2, y, z], [x + w / 2, y, z + h], [x - w / 2, y, z + h]].map((p) => this.at(p));
      this.svg(`<path class="${cls}" d="${K.pathOf(q, true)}"/>`);
    }
    molette(x, y, z, r, h) {
      this.cyl(x, y, z, r, h); this.svg(K.lineSvg(K.knurl(x, y, r, z, z + h, 30, this.P), { tone: 'lo' }));
      this.anneau(x, y, r * 0.5, z + h);
    }
    voyant(id, x, y, z) {
      const [a, b] = this.at([x, y, z]);
      this.svg(`<circle data-id="${id}" class="voyant" cx="${a.toFixed(1)}" cy="${b.toFixed(1)}" r="3"/>`);
    }

    // ---- ensembles réutilisés
    socle(x0, x1, y0, y1, ep = 9) {                                                        // le dessus du socle est à z = 0
      const plan = { x: x0, y: y0, w: x1 - x0, d: y1 - y0, r: 8 };
      this.groupe(-1e6, () => {
        this.svg(`<path class="iso-halo" d="${K.haloOf(plan, -ep - 5, ep, this.P)}"/>`);
        for (const [x, y] of K.corners(plan, 20)) this.cyl(x, y, -ep - 5, 8, 5, { ton: 'lo' });
        this.solide(K.slabOf(plan, -ep, ep, this.P, 8, 1.5));
        this.svg(K.lineSvg(K.planOutline(K.insetPlan(plan, 5), 0, this.P), { tone: 'faint' }));
        this.vis(K.corners(plan, 12).map(([x, y]) => [x, y, 0]), 2.6);
      });
    }
    tapis(cle, x0, x1, y, larg = 16, z = 14, pas = 7) {                                    // convoyeur : pieds, longerons, rouleaux
      this.groupe(cle, () => {
        const m = (x0 + x1) / 2, long = x1 - x0, nb = Math.max(2, Math.round(long / 55) + 1);
        for (let i = 0; i < nb; i++) {
          const x = x0 + 5 + (i * (long - 10)) / (nb - 1);
          this.boite(x, y - larg / 2 + 2, 0, 4, 3, z - 4); this.boite(x, y + larg / 2 - 2, 0, 4, 3, z - 4);
          this.boite(x, y + larg / 2 - 2, 0, 8, 6, 1.4, { ton: 'lo' });
        }
        this.boite(m, y, z - 4, long, larg, 4, { r: 2 });
        let d = ''; for (let x = x0 + 4; x <= x1 - 3; x += pas) d += K.lineOnTop([x, y - larg / 2 + 1.6], [x, y + larg / 2 - 1.6], z, this.P);
        this.svg(K.lineSvg(d, { tone: 'faint' }));
        for (const c of [-1, 1]) this.trait([x0 + 1, y + c * (larg / 2 - 1.6), z], [x1 - 1, y + c * (larg / 2 - 1.6), z], 'lo');
        this.vis([[x0 + 2.5, y, z], [x1 - 2, y, z]], 1);
      });
    }
    disques(x, y, z, r, h, nb, o = {}) {                                                   // le symbole d'une base : des disques empilés
      for (let i = 0; i < nb; i++) {
        this.cyl(x, y, z + i * (h + 1.6), r, h, o);
        if (i < nb - 1) this.cyl(x, y, z + i * (h + 1.6) + h, r - 2.5, 1.6, { ton: 'lo', pli: 'none' });
        this.svg(K.lineSvg(K.sideArc(x, y, r, z + i * (h + 1.6) + h / 2, this.P), { tone: 'faint' }));
      }
      const haut = z + nb * (h + 1.6) - 1.6;
      this.anneau(x, y, r - 3, haut, 'faint'); this.vis([[x - r + 6, y, haut], [x + r - 6, y, haut], [x, y, haut]], 1.2);
      return haut;
    }
    antenne(x, y, haut = 60) {                                                             // une source publique, dehors
      this.cyl(x, y, 0, 13, 4); this.vis([[x + 9, y, 4], [x, y + 9, 4], [x - 9, y, 4], [x, y - 9, 4]], 1);
      this.cyl(x, y, 4, 7, 5); this.cyl(x, y, 9, 2.6, haut - 9, { pli: 'none' });
      for (let z = 20; z < haut - 6; z += 12) { this.cyl(x, y, z, 4, 2); }
      this.cyl(x, y, haut, 5, 5); this.cyl(x, y, haut + 5, 15, 2.5, { c: '#38bdf8' });
      this.anneau(x, y, 11, haut + 7.5, 'mid'); this.anneau(x, y, 6, haut + 7.5, 'mid');
      this.cyl(x, y, haut + 7.5, 1.4, 9); this.cyl(x, y, haut + 16.5, 2.6, 2.6, { ton: 'hi', c: '#0ea5e9' });
    }

    // ---- messages : des modèles dessinés une fois, puis placés avec <use>
    cube(nom, c, o = {}) {
      const avant = this.pile, t = o.t ?? TAILLE; this.pile = [];
      this.boite(0, 0, 0, t, t, o.h ?? t * 0.8, { c, r: 1.2, ton: o.ton ?? 'hi', pli: 'lo', biseau: 0 });
      this.svg(K.lineSvg(K.lineOnTop([0, -t / 2], [0, t / 2], o.h ?? t * 0.8, this.P), { tone: 'mid' }));
      if (o.croix) for (const s of [-1, 1]) this.svg(K.lineSvg(K.lineOnTop([-t / 2, -s * t / 2], [t / 2, s * t / 2], o.h ?? t * 0.8, this.P), { tone: 'hi' }));
      this.modeles[nom] = this.pile.join(''); this.pile = avant;
    }
    bille(nom, c) {
      const [x, y] = this.at([0, 0, 4.2]), r = 4.4 * this.P.scale * 1.26;
      this.modeles[nom] = `<circle class="bille" style="--c:${c}" cx="${x}" cy="${y}" r="${r}"/><circle class="bille-reflet" cx="${x - r * 0.3}" cy="${y - r * 0.35}" r="${r * 0.28}"/>`;
    }

    // ---- étiquettes : à plat devant la figure, reliées à la pièce par un trait
    etiquette(id, p, titre, sous = '', { lift = 26, dx = 0, c = '#2a2140', va } = {}) {
      this.etiquettes.push({ id, p, titre, sous, lift, dx, c, va });
    }
    dimensions(titre, sous) { return [Math.max(titre.length * 7.4, sous.length * 6.1) + 16, sous ? 31 : 19]; }
    dessinEtiquette(e) {
      const [x, y] = this.at(e.p), [l, h] = this.dimensions(e.titre, e.sous);
      return `<g data-tag="${e.id}" class="tag3d${e.va ? ' lien' : ''}" ${e.va ? `data-va="${e.va}" role="link" tabindex="0"` : ''} style="--c:${e.c}" transform="translate(${x.toFixed(1)} ${y.toFixed(1)})">
        <path class="tige" d="M0 0L${e.dx} ${-e.lift}"/><circle class="pied" r="2.4"/>
        <g transform="translate(${e.dx} ${-e.lift})"><rect x="${-l / 2}" y="${-h}" width="${l}" height="${h}" rx="7"/>
        <text class="t" y="${-h + 13.5}">${esc(e.titre)}</text><text class="s" y="-7">${esc(e.sous)}</text></g></g>`;
    }

    // ---- affichage
    monter(el, label) {
      this.pieces.sort((a, b) => a.cle - b.cle);
      const defs = Object.entries(this.modeles).map(([k, s]) => `<g id="m-${k}">${s}</g>`).join('');
      el.innerHTML = K.figureSvg({ width: this.w, height: this.h, label,
        body: `<defs>${defs}</defs>${this.pieces.map((p) => p.s).join('')}<g>${this.etiquettes.map((e) => this.dessinEtiquette(e)).join('')}</g>` });
      el.querySelectorAll('[data-id]').forEach((g) => { this.noeuds[g.dataset.id] = g; });
      el.querySelectorAll('[data-tag]').forEach((g) => { this.noeuds['tag:' + g.dataset.tag] = g; });
      this.o = this.at([0, 0, 0]);
    }
    messages(id, liste) {                                                                  // liste de { m: modèle, x, y, z, a: opacité }
      const g = this.noeuds[id];
      liste.sort((a, b) => this.prof(a.x, a.y, a.z) - this.prof(b.x, b.y, b.z));
      while (g.childNodes.length < liste.length) g.appendChild(document.createElementNS('http://www.w3.org/2000/svg', 'use'));
      while (g.childNodes.length > liste.length) g.lastChild.remove();
      liste.forEach((q, i) => {
        const u = g.childNodes[i], [x, y] = this.at([q.x, q.y, q.z]);
        const h = '#m-' + q.m, t = `translate(${(x - this.o[0]).toFixed(1)} ${(y - this.o[1]).toFixed(1)})`, a = String(q.a ?? 1);
        if (u.h !== h) u.setAttribute('href', u.h = h);
        if (u.t !== t) u.setAttribute('transform', u.t = t);
        if (u.a !== a) u.setAttribute('opacity', u.a = a);
      });
    }
    bouger(id, d) { this.noeuds[id].setAttribute('transform', K.translateAlong(this.P, d)); }
    peindre(id, f) { const avant = this.pile; this.pile = []; f(); this.noeuds[id].innerHTML = this.pile.join(''); this.pile = avant; }
    voir(id, oui) { this.noeuds[id].style.display = oui ? '' : 'none'; }
    opacite(id, a) { this.noeuds[id].style.opacity = a; }
    allumer(id, etat) { this.noeuds[id].dataset.etat = etat; }                             // ok | ko | att | off
    ecrire(id, titre, sous = '', etat = '') {
      const g = this.noeuds['tag:' + id], cle = titre + '|' + sous + '|' + etat;
      if (g.cle === cle) return; g.cle = cle; g.dataset.etat = etat;
      const [l, h] = this.dimensions(titre, sous), r = g.querySelector('rect'), t = g.querySelector('.t');
      r.setAttribute('x', -l / 2); r.setAttribute('y', -h); r.setAttribute('width', l); r.setAttribute('height', h);
      t.textContent = titre; t.setAttribute('y', -h + 13.5); g.querySelector('.s').textContent = sous;
    }
    deplacer(id, p) {
      const [x, y] = this.at(p); this.noeuds['tag:' + id].setAttribute('transform', `translate(${x.toFixed(1)} ${y.toFixed(1)})`);
    }
  }

  // Le vrai calcul de partition : murmur2, le hachage du partitioner « murmur2_random » de nos producers.
  function murmur2(texte) {
    const b = new TextEncoder().encode(texte), m = 0x5bd1e995; let h = 0x9747b28c ^ b.length, i = 0;
    for (; i + 4 <= b.length; i += 4) {
      let k = b[i] | (b[i + 1] << 8) | (b[i + 2] << 16) | (b[i + 3] << 24);
      k = Math.imul(k, m); k ^= k >>> 24; k = Math.imul(k, m); h = Math.imul(h, m) ^ k;
    }
    const r = b.length - i;
    if (r === 3) h ^= b[i + 2] << 16; if (r >= 2) h ^= b[i + 1] << 8; if (r >= 1) { h ^= b[i]; h = Math.imul(h, m); }
    h ^= h >>> 13; h = Math.imul(h, m); return h ^ (h >>> 15);
  }
  const partitionDe = (cle, nb) => (murmur2(cle) & 0x7fffffff) % nb;
  const unDid = () => 'did:plc:' + Array.from({ length: 24 }, () => 'abcdefghijklmnopqrstuvwxyz234567'[Math.floor(Math.random() * 32)]).join('');

  const figures = [];
  return { K, Scene, PARTITIONS, TAILLE, n, esc, murmur2, partitionDe, unDid, figures, figure: (f) => figures.push(f),
    vers: (a, b, dt, tau = 0.15) => a + (b - a) * (1 - Math.exp(-dt / tau)), borne: (v, a, b) => Math.min(b, Math.max(a, v)) };
})();
