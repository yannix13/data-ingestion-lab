/* Les deux connecteurs : aller chercher ce qui est nouveau depuis la date notée, moins une marge. */
(() => {
  const { PARTITIONS: C, n, figure, partitionDe, unDid } = window.Anatomie;
  const X0 = -212, X1 = 58, L = X1 - X0, MARGE = L / 6;               // 6 h avec 1 h de marge, ou 30 min avec 5 min : même proportion
  const DERIVE = 5.5, SORTIE = 106;
  const YV = (p) => -6 + (p - 1) * 30;
  const BANCS = {
    b: { y: -60, nom: 'bluesky.py', source: 'API searchPosts', fenetre: 360, marge: '1 h', c: '#38bdf8', etat: 'bluesky-recherche:kafka' },
    p: { y: 62, nom: 'postgres.py', source: 'PostgreSQL : mentions', fenetre: 30, marge: '5 min', c: '#93c5fd', etat: 'postgres:mentions' },
  };

  figure({
    id: 'connecteurs', titre: 'Les connecteurs : bluesky.py et postgres.py', echelle: '1 pièce = 1 post ou 1 ligne', vitesses: [1, 3],
    accroche: "Deux sources qui <b>n'envoient rien toutes seules</b>. Chaque lancement repart de la date notée, recule d'une marge, ramasse tout ce qui est plus récent, puis note la nouvelle date.",
    scene: { w: 1200, h: 640, azimuth: 58, headroom: 34, points: [[-240, -118, 0], [240, -118, 0], [-240, 112, -12], [240, 112, -12], [-200, -90, 50]] },
    dessiner(S) {
      S.cube('b', '#38bdf8', { t: 8 }); S.cube('p', '#6366f1', { t: 8 }); S.cube('retard', '#f43f5e', { t: 8 }); S.cube('suppr', '#64748b', { t: 8, croix: true });
      S.cube('b-lu', '#dbeffa', { t: 8, ton: 'mid' }); S.cube('p-lu', '#e2e3fb', { t: 8, ton: 'mid' });
      C.forEach((c, p) => S.cube('k' + p, c, { t: 8 }));
      S.socle(-242, 242, -120, 114);
      for (const [id, b] of Object.entries(BANCS)) {
        S.groupe(S.prof(0, b.y) - 100, () => {                        // le banc : une règle graduée en temps
          S.boite((X0 + X1) / 2, b.y, 0, L + 16, 30, 9, { r: 2, biseau: 0.8 });
          const g = window.ISO_KIT.topTicks(X0, X1, L / 30, 5, b.y + 9.4, 9, [2.4, 4.6], S.P); S.svg(window.ISO_KIT.lineSvg(g.minor) + window.ISO_KIT.lineSvg(g.major, { tone: 'mid' }));
          S.boite((X0 + X1) / 2, b.y - 13.4, 9, L + 16, 2, 4, { r: 0.5 }); S.vis([[X0 - 5, b.y - 6, 9], [X1 + 5, b.y - 6, 9]], 1.1);
          S.texteFace(X0 + 4, b.y + 15.3, 2.6, id === 'b' ? 'il y a 6 h' : 'il y a 30 min', 6, 'hi', 'start'); S.texteFace(X1 - 2, b.y + 15.3, 2.6, 'maintenant', 6, 'hi', 'end');
        });
        S.couche('zone-' + id, S.prof(0, b.y) - 99);
        S.piece('bras-ar-' + id, S.prof(0, b.y) - 98, () => S.boite(0, b.y - 18, 0, 7, 5, 34));
        S.couche('pieces-' + id, S.prof(0, b.y) - 97);
        S.piece('pin-' + id, S.prof(0, b.y) - 96, () => { S.boite(0, b.y, 20, 2.6, 34, 3, { c: '#10b981', ton: 'hi' }); S.boite(0, b.y + 16.6, 0, 5, 3, 23, { c: '#10b981' }); });
        S.piece('bras-av-' + id, S.prof(0, b.y) - 95, () => {
          S.boite(0, b.y + 21, 0, 7, 5, 34); S.boite(0, b.y + 1, 34, 10, 48, 6, { r: 1.5, c: '#a78bfa', ton: 'hi' }); S.boite(0, b.y + 1, 40, 13, 14, 9, { r: 2 });
          S.vis([[0, b.y - 18, 40], [0, b.y + 18, 40]], 1);
        });
      }
      for (const id of ['b', 'p']) {                                  // de chaque banc vers le topic
        const y0 = BANCS[id].y - 31;
        S.tapis(S.prof(0, y0) - 130, X0, SORTIE, y0, 13, 9); S.couche('tapis-' + id, S.prof(0, y0) - 129);
      }
      S.groupe(S.prof(160, 0) - 60, () => {
        S.boite(170, -6, 0, 116, 100, 6, { r: 4, biseau: 1 });
        for (let p = 0; p < 3; p++) { S.boite(170, YV(p), 6, 106, 18, 3, { r: 1 }); S.trait([118, YV(p) - 8, 9], [222, YV(p) - 8, 9]); S.boite(225, YV(p), 6, 4, 18, 11, { c: C[p] }); S.texteFace(206, YV(p) + 9.2, 6.4, '', 4); }
        S.vis([[116, -52, 6], [224, -52, 6], [116, 40, 6], [224, 40, 6]], 1.3);
      });
      S.couche('topic', S.prof(170, 0) - 40);
      S.etiquette('src-b', [X0 + 30, BANCS.b.y - 13, 13], BANCS.b.source, 'posts triés par date', { lift: 48, c: '#0284c7' });
      S.etiquette('src-p', [X0 + 24, BANCS.p.y - 13, 13], BANCS.p.source, 'triée par updated_at', { lift: 44, c: '#1d4ed8' });
      S.etiquette('bras-b', [0, BANCS.b.y, 49], 'bluesky.py', '', { lift: 12, c: '#7c3aed' }); S.etiquette('bras-p', [0, BANCS.p.y, 49], 'postgres.py', '', { lift: 12, c: '#7c3aed' });
      S.etiquette('pin-b', [0, BANCS.b.y + 18, 3], 'date notée', '', { lift: -46, c: '#047857' }); S.etiquette('pin-p', [0, BANCS.p.y + 18, 3], 'date notée', '', { lift: -46, c: '#047857' });
      S.etiquette('topic', [170, -40, 9], 'bluesky.veille.v1', '3 partitions', { lift: 58, dx: 16, c: '#1d4ed8' });
    },
    simuler(S) {
      let avecMarge = true, envoyes = 0, doublons = 0, message = '', auto = 3, tourne = 0, num = 40, info = 0;
      const tapis = [], rails = [[], [], []];
      const E = {};
      for (const id of ['b', 'p']) {
        E[id] = { o: [], ajout: 0, pin: X1 - 70, bras: X1 + 15, scan: null, bilan: '' };
        for (let x = X0 + 12; x < X1; x += id === 'b' ? 17 : 27) E[id].o.push({ x: x + Math.random() * 5, vu: x < X1 - 70, lu: x < X1 - 70, id: num++, cle: id === 'b' ? unDid() : String(num) });
      }
      const dire = (t) => { message = t; info = 9; };
      const lancer = (id) => {
        const e = E[id]; if (e.scan) return;
        const depuis = Math.max(X0, e.pin - (avecMarge ? MARGE : 0));
        // Bluesky donne les posts du plus récent au plus ancien ; notre SELECT, du plus ancien au plus récent
        e.scan = { depuis, sens: id === 'b' ? -1 : 1, max: null, n: 0, d: 0 }; e.bras = id === 'b' ? X1 + 15 : depuis - 2;
      };
      const main = (f) => () => { auto = 14; f(); };
      const pg = () => E.p.o.filter((q) => !q.suppr && q.x > X0 + 40 && q.x < X1 - 30 && q.lu);
      return {
        boutons: [
          { t: () => 'Lancer bluesky.py', non: () => !!E.b.scan, f: main(() => lancer('b')) },
          { t: () => 'Post indexé en retard', f: main(() => { E.b.o.push({ x: X1 - 24, retard: true, id: num++, cle: unDid() }); dire("Un post publié plus tôt vient seulement d'apparaître dans la recherche (jusqu'à 31 min de retard observées)."); }) },
          { t: () => 'Lancer postgres.py', non: () => !!E.p.scan, f: main(() => lancer('p')) },
          { t: () => 'DELETE', f: main(() => { const q = pg().at(-1); if (q) { E.p.o.splice(E.p.o.indexOf(q), 1); dire("La ligne a disparu : aucun SELECT ne pourra la montrer. Kafka ne recevra rien."); } }) },
          { t: () => 'Soft delete', f: main(() => { const q = pg().at(-1); if (q) { Object.assign(q, { x: X1 - 3, suppr: true, vu: false, lu: false }); dire('deleted_at et updated_at = now() : la ligne revient au présent, elle partira au prochain lancement.'); } }) },
          { t: () => 'UPDATE sans updated_at', f: main(() => { const q = pg().filter((r) => r.x < E.p.pin - MARGE)[0]; if (q) { q.retard = true; q.lu = false; dire("La ligne a changé, mais sa date est restée ancienne : le connecteur ne la verra pas."); } }) },
          { t: () => (avecMarge ? 'Marge : oui' : 'Marge : non'), on: () => avecMarge, f: () => { avecMarge = !avecMarge; } },
        ],
        pas(dt) {
          info -= dt; auto -= dt; if (auto <= 0) { auto = 7; lancer(tourne++ % 2 ? 'p' : 'b'); }
          for (const id of ['b', 'p']) {
            const e = E[id], b = BANCS[id];
            if (!e.scan) {                                            // le temps passe : tout recule vers la gauche
              for (const q of e.o) q.x -= DERIVE * dt; e.pin = Math.max(X0, e.pin - DERIVE * dt);
              e.ajout += dt * (id === 'b' ? 0.42 : 0.24); if (e.ajout > 1) { e.ajout = Math.random() * 0.3; e.o.push({ x: X1 - 3, id: num++, cle: id === 'b' ? unDid() : String(num) }); }
              e.o = e.o.filter((q) => q.x > X0 + 2); e.bras += (X1 + 15 - e.bras) * Math.min(1, dt * 3); continue;
            }
            const s = e.scan, avant = e.bras; e.bras += s.sens * 95 * dt;
            for (const q of e.o) if (q.x > s.depuis + 0.01 && (q.x - avant) * (q.x - e.bras) <= 0 && q.pris !== s) {
              q.pris = s; s.n++; if (q.vu) { s.d++; doublons++; } q.vu = q.lu = true; q.retard = false; envoyes++;
              s.max = Math.max(s.max ?? -1e9, q.x); tapis.push({ id, x: q.x, p: partitionDe(q.cle, 3), suppr: q.suppr });
            }
            const fini = s.sens < 0 ? e.bras <= s.depuis : e.bras >= X1 + 15;
            if (fini && !tapis.some((q) => q.id === id)) {            // flush() terminé : on note la date seulement maintenant
              if (s.max !== null) e.pin = Math.max(s.max, X0);
              e.bilan = `${s.n} envoyés, dont ${s.d} déjà vus`; e.scan = null;
            } else if (fini) e.bras = s.sens < 0 ? s.depuis : X1 + 15;
          }
          for (const q of tapis) { q.x += 105 * dt; if (q.x > 128) { q.fini = true; rails[q.p].push({ id: q.id, suppr: q.suppr, a: 0 }); if (rails[q.p].length > 10) rails[q.p].shift(); } }
          for (let i = tapis.length - 1; i >= 0; i--) if (tapis[i].fini) tapis.splice(i, 1);
        },
        peindre() {
          for (const id of ['b', 'p']) {
            const e = E[id], b = BANCS[id];
            S.messages('pieces-' + id, e.o.map((q) => ({ m: q.retard ? 'retard' : q.suppr ? 'suppr' : q.lu ? id + '-lu' : id, x: q.x, y: b.y - 3, z: 9 })));
            const y0 = b.y - 31;
            S.messages('tapis-' + id, tapis.filter((q) => q.id === id).map((q) => { const g = Math.min(1, Math.max(0, (q.x - SORTIE + 6) / 34)); return { m: 'k' + q.p, x: q.x, y: y0 + (YV(q.p) - y0) * g, z: 9 }; }));
            const debut = Math.max(X0, e.pin - (avecMarge ? MARGE : 0));
            S.noeuds['zone-' + id].innerHTML = `<path class="zone" d="${window.ISO_KIT.pathOf([[debut, -12], [e.pin, -12], [e.pin, 9], [debut, 9]].map(([x, y]) => S.at([x, b.y + y, 9.1])), true)}"/>`;
            S.bouger('pin-' + id, [e.pin, 0, 0]); for (const c of ['ar', 'av']) S.bouger(`bras-${c}-${id}`, [e.bras, 0, 0]);
            S.deplacer('bras-' + id, [e.bras, b.y, 49]); S.deplacer('pin-' + id, [e.pin, b.y + 18, 3]);
            S.ecrire('bras-' + id, b.nom, e.scan ? (id === 'b' ? 'pages, du + récent' : 'lit les lignes') : 'au repos', e.scan ? 'ok' : '');
            const min = ((X1 - e.pin) / L) * b.fenetre;
            S.ecrire('pin-' + id, 'date notée', `il y a ${min > 90 ? (min / 60).toFixed(1).replace('.', ',') + ' h' : Math.round(min) + ' min'}`);
          }
          const l = []; rails.forEach((r, p) => r.forEach((_, i) => l.push({ m: 'k' + p, x: 122 + i * 10.4, y: YV(p), z: 9 })));
          S.messages('topic', l); S.ecrire('topic', 'bluesky.veille.v1', `${n(envoyes)} ajoutés`);
        },
        mesures: () => [['Envoyés à Kafka', n(envoyes)], ['Dont déjà envoyés', n(doublons)], ['Dernier bluesky.py', E.b.bilan || '—'], ['Dernier postgres.py', E.p.bilan || '—']],
        info: () => (info > 0 ? message : E.b.scan ? 'bluesky.py : pages de 100 posts, du plus récent au plus ancien, jusqu’à la date de départ.' : E.p.scan ? 'postgres.py : SELECT … WHERE updated_at > date, trié du plus ancien au plus récent.'
          : avecMarge ? 'Zone jaune = la marge, relue à chaque lancement. Elle crée des doublons connus, écartables par event_id.' : 'Sans marge : ce qui apparaît en retard derrière la date notée ne sera jamais lu.'),
      };
    },
    pieces: [
      ['Règle graduée', 'Le temps. À droite, maintenant ; tout recule vers la gauche. Les durées sont accélérées'],
      ['Fanion vert', 'La date notée dans <code>etat_connecteurs.json</code>, écrite seulement quand tout est livré'],
      ['Zone jaune', 'La marge relue : 1 h pour Bluesky, 5 min pour PostgreSQL'],
      ['Portique violet', 'Un lancement du connecteur : <code>extract()</code> puis <code>to_event()</code>'],
      ['Pièce pâle / vive', 'Déjà envoyée / nouvelle. Rouge : elle risque d’être ratée'],
      ['Couleur sur le tapis', 'La partition, choisie par la clé : le <code>did</code> ou l’<code>id</code> de la ligne'],
    ],
    essais: ['Lance <code>bluesky.py</code>, puis ajoute un post en retard, puis relance. Refais-le avec la marge désactivée.', 'Fais un <code>DELETE</code> puis lance <code>postgres.py</code> : rien ne part. Compare avec le soft delete.', 'Fais un <code>UPDATE</code> sans <code>updated_at</code> : la pièce rouge n’est jamais ramassée.'],
  });
})();
