/* Vue d'ensemble : toute l'usine. Cliquer sur une étiquette ouvre la machine en détail. */
(() => {
  const { PARTITIONS: C, n, figure } = window.Anatomie;
  const YJ = -70, YR = 46, YP = 132, YV = 89, YS = -114, YL = -26;                                  // les trois lignes : Jetstream, recherche, PostgreSQL
  // Les chemins que suivent les messages : [x, y, z] successifs
  const V = 62;                                                       // vitesse, en unités par seconde
  const machine = (S, x, y, id) => S.groupe(S.prof(x, y + 6), () => {  // un script Python : un bâti, un capot, un voyant
    S.boite(x, y - 13, 0, 34, 6, 40); S.boite(x, y + 13, 0, 34, 6, 40);
    S.vis([[x - 12, y + 13, 40], [x + 12, y + 13, 40]], 1);
    S.boite(x, y, 40, 38, 34, 9, { r: 3 }); S.boite(x, y, 49, 24, 20, 4, { r: 2 });
    for (let i = -8; i <= 8; i += 4) S.trait([x + i, y - 7, 53], [x + i, y + 7, 53], 'lo');
    S.boite(x, y + 16.6, 8, 22, 1.2, 14, { r: 0.4 }); S.voyant(id, x - 12, y + 17, 44.5);
  });

  figure({
    id: 'ensemble', titre: "Vue d'ensemble", echelle: '1 cube = environ 100 messages (flux Jetstream)',
    accroche: "Toute l'app sur un seul plateau : trois sources, trois scripts qui écrivent, deux topics, deux consumers. <b>Clique sur une étiquette</b> pour ouvrir la machine en détail.",
    scene: { w: 1200, h: 680, azimuth: 56, headroom: 34, pad: 34, points: [[-270, -130, 0], [290, -130, 0], [-270, 170, 0], [290, 170, 0], [-250, YJ, 82], [250, -110, 70]] },
    dessiner(S) {
      C.forEach((c, p) => { S.cube('p' + p, c); });
      S.bille('brut', '#7dd3fc'); S.cube('tick', '#fde047', { t: 11 }); S.cube('ligne', '#cbd5e1', { h: 3 });
      S.socle(-272, 292, -138, 172);
      S.groupe(S.prof(-240, YJ), () => S.antenne(-240, YJ, 58));
      S.groupe(S.prof(-240, YR), () => S.antenne(-240, YR, 40));
      S.groupe(S.prof(-240, YP), () => S.disques(-240, YP, 0, 17, 9, 3, { c: '#93c5fd' }));
      for (const [y, x1] of [[YJ, -20], [YR, -20], [YP, -20]]) S.tapis(S.prof(-120, y) - 40, -218, x1, y, 16, 14);
      machine(S, -130, YJ, 'v-prod'); machine(S, -130, YR, 'v-rech'); machine(S, -130, YP, 'v-pg');
      // les deux topics : un rail par partition, dans un même châssis (le broker)
      const topic = (y, nb, pas, id) => {
        S.groupe(S.prof(-20, y - 60) - 30, () => {
          S.boite(46, y, 0, 130, nb * pas + 12, 8, { r: 4, biseau: 1.2 });
          for (let p = 0; p < nb; p++) {
            const ly = y + (p - (nb - 1) / 2) * pas;
            S.boite(46, ly, 8, 118, pas - 3, 2.5, { r: 1, ton: 'lo' });
            S.trait([-12, ly - pas / 2 + 1.5, 10.5], [104, ly - pas / 2 + 1.5, 10.5]);
            S.boite(107, ly, 8, 5, pas - 3, 6, { c: C[p] });
          }
          S.vis([[-14, y - (nb * pas) / 2 - 3, 8], [106, y - (nb * pas) / 2 - 3, 8], [-14, y + (nb * pas) / 2 + 3, 8], [106, y + (nb * pas) / 2 + 3, 8]], 1.2);
        });
      };
      topic(YJ, 6, 14, 'j'); topic(YV, 3, 16, 'v');
      S.tapis(S.prof(150, YS) - 40, 114, 232, YS, 16, 14); S.tapis(S.prof(150, YL) - 40, 114, 232, YL, 16, 14);
      machine(S, 168, YS, 'v-stock'); machine(S, 168, YL, 'v-live');
      S.groupe(S.prof(255, YS), () => S.disques(255, YS, 0, 19, 10, 4, { c: '#c4b5fd' }));
      S.groupe(S.prof(255, YL), () => {                              // le navigateur
        S.boite(255, YL - 4, 0, 26, 16, 3, { r: 3 }); S.boite(255, YL - 6, 3, 6, 4, 14);
        S.boite(255, YL - 4, 16, 50, 5, 34, { r: 1.5 }); S.ecran(255, YL - 1.4, 19, 44, 28);
        const q = [[-20, 24], [-12, 30], [-4, 27], [4, 38], [12, 33], [20, 42]].map(([a, b]) => S.at([255 + a, YL - 1.4, b]));
        S.svg(`<path class="courbe" d="${window.ISO_KIT.pathOf(q)}"/>`);
      });
      S.groupe(S.prof(175, YV), () => {                               // l'emplacement libre : personne ne lit bluesky.veille.v1
        S.boite(175, YV, 0, 52, 44, 1.4, { r: 4, ton: 'lo' });
        for (const [a, b] of [[-20, -16], [20, -16], [-20, 16], [20, 16]]) { S.cyl(175 + a, YV + b, 1.4, 2.4, 3); }
        S.texteDessus(175, YV + 3, 1.4, 'libre', 9);
      });
      // Trois couches de messages : sous les capots des machines, entre leurs flancs
      S.couche('c-j', S.prof(-130, YJ) - 1); S.couche('c-jt', S.prof(60, YJ) + 60); S.couche('c-s', S.prof(168, YS) - 1); S.couche('c-l', S.prof(168, YL) - 1);
      S.couche('c-r', S.prof(-130, YR) - 1); S.couche('c-p', S.prof(-130, YP) - 1); S.couche('c-v', S.prof(60, YV) + 40);

      S.etiquette('jet', [-240, YJ, 78], 'Bluesky Jetstream', 'WebSocket, push', { lift: 14, c: '#0284c7' });
      S.etiquette('prod', [-130, YJ, 53], 'producer.py', 'enveloppe + clé did', { va: 'producer', c: '#7c3aed' });
      S.etiquette('topic', [40, YJ, 18], 'bluesky.jetstream.v1', '6 partitions', { va: 'topic', lift: 76, c: '#1d4ed8' });
      S.etiquette('stock', [168, YS, 53], 'consumer.py', 'g_stockage', { va: 'stockage', lift: 24, c: '#7c3aed' });
      S.etiquette('sql', [255, YS, 46], 'SQLite', 'evenements', { va: 'stockage', lift: 14, c: '#6d28d9' });
      S.etiquette('live', [168, YL, 53], 'live.py', 'dashboard-live', { va: 'live', lift: 10, c: '#7c3aed' });
      S.etiquette('nav', [255, YL + 6, 2], 'Navigateur', '1 tick / s', { va: 'live', lift: -44, c: '#0f766e' });
      S.etiquette('rech', [-240, YR, 60], 'API searchPosts', 'REST, pull', { va: 'connecteurs', lift: 12, c: '#0284c7' });
      S.etiquette('crech', [-130, YR, 53], 'bluesky.py', 'connecteur, batch', { va: 'connecteurs', lift: 12, c: '#7c3aed' });
      S.etiquette('pg', [-240, YP, 30], 'PostgreSQL', 'table mentions', { va: 'connecteurs', lift: 12, c: '#1d4ed8' });
      S.etiquette('cpg', [-130, YP, 53], 'postgres.py', 'connecteur, batch', { va: 'connecteurs', lift: 8, c: '#7c3aed' });
      S.etiquette('veille', [46, YV, 18], 'bluesky.veille.v1', '3 partitions', { va: 'connecteurs', lift: 44, c: '#1d4ed8' });
      S.etiquette('vide', [175, YV, 3], 'Aucun consumer', 'personne ne lit', { lift: 22, c: '#94a3b8' });
    },
    simuler(S) {
      let t = 0, ajout = 0, tick = 0, prod = true, stock = true, lot = null, alterne = 0, veille = 0;
      const m = [];                                                   // messages en route : { l: ligne, x, ... }
      const lancer = (l) => { lot = { l, reste: 7, a: 0 }; };
      return {
        boutons: [
          { t: () => (prod ? 'Arrêter producer.py' : 'Relancer producer.py'), on: () => !prod, f: () => { prod = !prod; } },
          { t: () => (stock ? 'Arrêter consumer.py' : 'Relancer consumer.py'), on: () => !stock, f: () => { stock = !stock; } },
          { t: () => 'Lancer bluesky.py', non: () => !!lot, f: () => lancer('r') },
          { t: () => 'Lancer postgres.py', non: () => !!lot, f: () => lancer('p') },
        ],
        pas(dt) {
          t += dt; ajout += dt * (prod ? 2.6 : 0); tick += dt;
          if (ajout > 1) { ajout--; m.push({ l: 'j', x: -216, p: Math.floor(Math.random() * 6) }); }
          if (tick > 1) { tick = 0; m.push({ l: 'n', x: 172 }); }
          if (!lot && t % 9 < dt) lancer(alterne++ % 2 ? 'p' : 'r');
          if (lot && (lot.a += dt) > 0.24) { lot.a = 0; m.push({ l: lot.l, x: -216, p: Math.floor(Math.random() * 3) }); if (!--lot.reste) lot = null; }
          for (const q of m) {
            q.x += V * dt;
            if (q.l === 'j' && q.x > 100) {                           // au bout du rail : CHAQUE groupe reçoit le message
              q.fini = true; m.push({ l: 'l', x: 114, p: q.p }); if (stock) m.push({ l: 's', x: 114, p: q.p });
            }
            if ((q.l === 'r' || q.l === 'p') && q.x > 86) { q.fini = true; veille++; }
            if ((q.l === 's' && q.x > 236) || (q.l === 'l' && q.x > 166) || (q.l === 'n' && q.x > 232)) q.fini = true;
          }
          for (let i = m.length - 1; i >= 0; i--) if (m[i].fini) m.splice(i, 1);
        },
        peindre() {
          const v = (l, f) => m.filter((q) => q.l === l && f(q)), glisse = (x) => Math.min(1, Math.max(0, (x + 34) / 26));
          const versRail = (q, y0, y1, pas, nb) => { const g = glisse(q.x); return { m: 'p' + q.p, x: q.x, y: y0 + (y1 + (q.p - (nb - 1) / 2) * pas - y0) * g, z: 14 - 3.5 * g }; };
          const brut = (q, y, m0) => ({ m: q.x < -130 ? m0 : 'p' + q.p, x: q.x, y, z: 14 });
          S.messages('c-j', v('j', (q) => q.x < -34).map((q) => brut(q, YJ, 'brut')));
          S.messages('c-jt', v('j', (q) => q.x >= -34).map((q) => versRail(q, YJ, YJ, 14, 6)));
          S.messages('c-r', v('r', (q) => q.x < -34).map((q) => brut(q, YR, 'brut')));
          S.messages('c-p', v('p', (q) => q.x < -34).map((q) => brut(q, YP, 'ligne')));
          S.messages('c-v', [...v('r', (q) => q.x >= -34).map((q) => versRail(q, YR, YV, 16, 3)), ...v('p', (q) => q.x >= -34).map((q) => versRail(q, YP, YV, 16, 3))]);
          S.messages('c-s', v('s', () => 1).map((q) => ({ m: 'p' + q.p, x: q.x, y: YS, z: 14 })));
          S.messages('c-l', [...v('l', () => 1).map((q) => ({ m: 'p' + q.p, x: q.x, y: YL, z: 14 })), ...v('n', () => 1).map((q) => ({ m: 'tick', x: q.x, y: YL, z: 14 }))]);
          S.allumer('v-prod', prod ? 'ok' : 'ko'); S.allumer('v-stock', stock ? 'ok' : 'ko'); S.allumer('v-live', 'ok');
          S.allumer('v-rech', m.some((q) => q.l === 'r') ? 'ok' : 'off'); S.allumer('v-pg', m.some((q) => q.l === 'p') ? 'ok' : 'off');
        },
        mesures: () => [['Flux Jetstream', prod ? '~440 msg/s' : '0 msg/s'], ['g_stockage', stock ? 'lit' : 'arrêté'], ['dashboard-live', 'lit'], ['Envoyés vers veille', n(veille)]],
        info: () => (!prod ? "Rien n'entre plus dans bluesky.jetstream.v1. Les consumers restent abonnés et attendent."
          : !stock ? "g_stockage est arrêté : son lag monte. dashboard-live continue, car chaque groupe a ses propres offsets."
            : 'Chaque message du topic Jetstream sort deux fois : une fois pour chaque consumer group.'),
      };
    },
    pieces: [
      ['Antennes', 'Les API de Bluesky : Jetstream envoie tout seul (push), <code>searchPosts</code> attend une demande (pull)'],
      ['Machines à capot', 'Tes scripts Python. Voyant vert = en cours, gris = au repos'],
      ['Rails colorés', 'Les partitions des deux topics, aux couleurs du dashboard'],
      ['Disques empilés', 'Les bases : PostgreSQL à gauche (source), SQLite à droite (destination)'],
      ['Socle vide', 'Aucun consumer ne lit encore <code>bluesky.veille.v1</code>'],
    ],
    essais: ['Arrête <code>consumer.py</code> : <code>live.py</code> continue. Deux groupes sont indépendants.', 'Lance un connecteur : un paquet de messages passe, puis plus rien. C’est du <b>batch</b>, alors que Jetstream est du <b>streaming</b>.'],
  });
})();
