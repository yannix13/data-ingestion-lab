/* live.py : compter des centaines de messages, n'en envoyer qu'un par seconde à chaque onglet. */
(() => {
  const { n, figure, vers } = window.Anatomie;
  // Proportions mesurées sur la capture de 10 s du 27/11 (4 374 événements ; « compte » = ce qui reste)
  const TYPES = [['like', 2848, '#f43f5e'], ['post', 469, '#3b82f6'], ['repost', 438, '#10b981'], ['follow', 385, '#8b5cf6'], ['autre', 99, '#94a3b8'], ['compte', 113, '#eab308'], ['block', 22, '#f97316']];
  const TOTAL = 4374, DEBIT = 440, XT = (i) => -128 + i * 31, YT = -34, H = 62, MAX = 330, YK = 20, XP = -142;
  const YE = (i) => -62 + i * 56;
  const CADRANS = [['Broker', -112], ['Lag g_stockage', -44], ['Lignes SQLite', 24]], YS = 82;

  figure({
    id: 'live', titre: 'live.py : agréger avant d’envoyer', echelle: '1 cube = environ 40 messages', vitesses: [1, 3],
    accroche: "Environ 440 messages arrivent chaque seconde. <code>live.py</code> les <b>compte</b> dans des colonnes, et chaque seconde prend une photo : <b>un seul message</b>, le tick, part vers chaque onglet.",
    scene: { w: 1160, h: 640, azimuth: 58, headroom: 36, points: [[-222, -86, 0], [222, -86, 0], [-222, 118, -12], [222, 118, -12], [-190, -34, 104], [170, -70, 60]] },
    dessiner(S) {
      const K = window.ISO_KIT;
      TYPES.forEach(([t, , c]) => S.cube(t, c, { t: 8 })); S.cube('tick', '#fde047', { t: 13, h: 9 });
      S.socle(-224, 224, -88, 120);
      S.groupe(S.prof(-196, YT), () => {                              // la trémie : poll()
        S.boite(-192, YT, 0, 30, 34, 6, { r: 3 }); S.boite(-192, YT, 6, 12, 14, 62); for (let z = 16; z < 62; z += 9) S.trait([-198, YT + 7, z], [-186, YT + 7, z]);
        S.boite(-192, YT, 68, 34, 34, 20, { r: 3, c: '#bfdbfe' }); S.vis([[-203, YT - 11, 88], [-181, YT - 11, 88], [-203, YT + 11, 88], [-181, YT + 11, 88]], 1.2); S.voyant('v-kafka', -192, YT + 17.4, 78);
      });
      S.groupe(S.prof(-60, YT) - 90, () => { S.boite(-35, YT, 0, 230, 34, 10, { r: 3, biseau: 1 }); S.vis([[-146, YT - 13, 10], [76, YT - 13, 10], [-146, YT + 13, 10], [76, YT + 13, 10]], 1.2); S.boite(-35, YT - 16, 10, 230, 3, 86, { r: 1 }); });
      TYPES.forEach(([t], i) => {
        S.groupe(S.prof(-60, YT) - 80 + i, () => { S.cyl(XT(i), YT, 10, 13, 3); });
        S.couche('niv' + i, S.prof(-60, YT) - 79.5 + i);
        S.groupe(S.prof(-60, YT) - 79.4 + i, () => {
          const c = K.cylinder(XT(i), YT, 11, 13, H, S.P, 36); S.svg(`<path class="vitre" d="${c.fill}"/>`); S.anneau(XT(i), YT, 11, 13 + H, 'mid');
          for (let z = 13 + H / 6; z < 13 + H - 1; z += H / 6) S.svg(K.lineSvg(K.sideArc(XT(i), YT, 11, z, S.P), { tone: 'faint' }));
          S.texteFace(XT(i), YT + 17.2, 2.6, t, 6, 'hi');
        });
      });
      S.groupe(S.prof(0, YT) - 91, () => { for (const x of [-150, -100, -50, 0, 50]) S.boite(x + 8, YT - 10, 84, 5, 16, 4, { r: 0.6 }); });
      S.groupe(S.prof(0, YT) - 30, () => {                            // le couloir du haut, accroché au mur : pas de pied devant les colonnes
        S.boite(-51, YT, 88, 250, 12, 4, { r: 2 }); let d = ''; for (let x = -172; x < 72; x += 6) d += K.lineOnTop([x, YT - 4.4], [x, YT + 4.4], 92, S.P);
        S.svg(K.lineSvg(d, { tone: 'faint' })); for (const c of [-4.4, 4.4]) S.trait([-175, YT + c, 92], [73, YT + c, 92]);
      });
      S.couche('pluie', S.prof(0, YT) - 29);
      S.groupe(S.prof(92, YT) - 20, () => { S.cyl(82, YT + 2, 0, 9, 12); S.boite(82, YT + 2, 12, 16, 11, 14, { r: 2, c: '#fde68a' }); S.voyant('v-verrou', 82, YT + 8, 19); });
      // l'appareil photo : photo() une fois par seconde, puis le rail des ticks
      S.tapis(S.prof(0, YK) - 40, -166, 128, YK, 16, 10);
      S.groupe(S.prof(0, YK) - 41, () => S.boite(XP, YK - 13, 0, 24, 5, 40));
      S.piece('presse', S.prof(0, YK) - 38, () => { S.boite(XP, YK + 13, 0, 24, 5, 40); S.boite(XP, YK, 40, 32, 36, 11, { r: 3, c: '#fde047', ton: 'hi' }); S.molette(XP, YK, 51, 6, 5); S.cyl(XP, YK, 33, 6, 7); S.vis([[XP - 11, YK + 13, 51], [XP + 11, YK + 13, 51]], 1.1); });
      S.couche('ticks', S.prof(0, YK) - 39); S.couche('ticks2', S.prof(130, 0) + 10);
      S.groupe(S.prof(128, YK) - 45, () => { S.cyl(132, YK, 0, 14, 10); S.anneau(132, YK, 10, 10); S.anneau(132, YK, 5, 10); });
      for (let i = 0; i < 3; i++) {
        S.groupe(S.prof(150, YE(i)) - 48, () => { S.boite(160, YE(i) + 8, 0, 50, 7, 10, { r: 1, ton: 'lo' }); });
        S.piece('ecran' + i, S.prof(190, YE(i)), () => {
          const x = 194, y = YE(i); S.boite(x, y - 2, 0, 24, 16, 3, { r: 3 }); S.boite(x, y - 5, 3, 6, 4, 10); S.boite(x, y - 3, 12, 46, 5, 34, { r: 1.5 }); S.ecran(x, y - 0.4, 15, 40, 28);
          S.svg(`<g data-id="courbe${i}"></g>`);
        });
      }
      // le thread de surveillance : trois cadrans relevés toutes les 2 s
      S.groupe(S.prof(-40, YS) - 40, () => { S.boite(-44, YS, 0, 190, 34, 8, { r: 3, biseau: 1 }); S.vis([[-134, YS - 13, 8], [46, YS - 13, 8], [-134, YS + 13, 8], [46, YS + 13, 8]], 1.2); });
      CADRANS.forEach(([, x], i) => S.groupe(S.prof(-40, YS) - 30 + i, () => {
        S.cyl(x, YS, 8, 15, 7, { ton: 'hi' }); S.svg(K.lineSvg(K.knurl(x, YS, 15, 8, 15, 48, S.P))); S.anneau(x, YS, 12.6, 15); const r = K.radialTicks(x, YS, 12, 24, 4, 15, [1.6, 3], S.P); S.svg(K.lineSvg(r.minor) + K.lineSvg(r.major, { tone: 'mid' }));
        S.svg(`<path data-id="aig${i}" class="iso-line" data-tone="lit" style="stroke:#dc2626;stroke-width:2"/>`);
      }));
      S.piece('sonde', S.prof(-40, YS) - 10, () => { S.boite(0, YS - 21, 0, 6, 5, 30); S.boite(0, YS - 8, 30, 6, 30, 4, { c: '#5eead4', ton: 'hi' }); S.cyl(0, YS, 22, 3, 8); });
      S.etiquette('poll', [-192, YT, 88], 'thread kafka', 'poll()', { lift: 20, c: '#1d4ed8' });
      S.etiquette('compt', [-35, YT - 16, 96], 'Stats : compteurs en mémoire', '', { lift: 30, c: '#7c3aed' });
      S.etiquette('verrou', [82, YT + 2, 26], 'verrou', 'libre', { lift: 58, dx: 10, c: '#b45309' });
      S.etiquette('photo', [XP, YK, 56], 'photo()', '', { lift: 12, dx: 0, c: '#a16207' });
      CADRANS.forEach(([t, x], i) => S.etiquette('cad' + i, [x, YS + 15, 10], t, '', { lift: -46, c: '#0f766e' }));
      S.etiquette('sonde', [0, YS - 8, 34], 'thread surveillance', 'toutes les 2 s', { lift: 14, dx: 0, c: '#0f766e' });
      for (let i = 0; i < 3; i++) S.etiquette('nav' + i, [194, YE(i) - 3, 46], 'Onglet ' + (i + 1), '', { lift: 8, c: '#0f766e' });
    },
    simuler(S) {
      const niveau = TYPES.map(() => 0), vus = TYPES.map(() => 0), pluie = [], ticks = [], courbes = [[], [], []];
      let kafka = true, onglets = 1, t = 0, surv = 0, sonde = 0, total = 0, dernier = 0, age = 0, clic = 0, lag = 1200, lignes = 326305, ajout = 0, envoyes = 0, flash = 0;
      const mesure = [1, 0.3, 0.5]; let lagVu = lag, lignesVues = lignes;
      const tirer = () => { let r = Math.random() * TOTAL; return TYPES.findIndex(([, q]) => (r -= q) < 0); };
      return {
        boutons: [
          { t: () => '+ 1 onglet', non: () => onglets >= 3, f: () => { onglets++; } }, { t: () => '− 1 onglet', non: () => onglets <= 0, f: () => { onglets--; } },
          { t: () => (kafka ? 'Arrêter Kafka' : 'Relancer Kafka'), on: () => !kafka, f: () => { kafka = !kafka; } },
        ],
        pas(dt) {
          t += dt; surv += dt; age += dt; flash = Math.max(0, flash - dt * 4);
          if (kafka) {
            ajout += 11 * dt; if (ajout > 1) { ajout--; const i = tirer(); pluie.push({ i, x: -178, z: 92 }); }
            TYPES.forEach(([, q], i) => { vus[i] += (DEBIT * q / TOTAL) * dt * (0.85 + 0.3 * Math.random()); }); lag += 330 * dt; lignes += 110 * dt;
          }
          for (const q of pluie) { if (q.x < XT(q.i)) q.x = Math.min(XT(q.i), q.x + 190 * dt); else { q.z -= 150 * dt; if (q.z < 15 + (niveau[q.i] / MAX) * H) q.fini = true; } }
          for (let i = pluie.length - 1; i >= 0; i--) if (pluie[i].fini) pluie.splice(i, 1);
          if (t >= 1) {                                               // le tick : photo sous verrou, puis remise à zéro
            t = 0; clic = 1; dernier = vus.reduce((a, b) => a + b, 0); total += dernier; vus.fill(0); flash = 1;
            ticks.push({ x: XP, v: dernier, vers: onglets }); envoyes += onglets;
          }
          clic = Math.max(0, clic - dt * 3.5);
          TYPES.forEach((_, i) => { niveau[i] = vers(niveau[i], vus[i], dt, vus[i] < niveau[i] ? 0.05 : 0.02); });
          for (const q of ticks) { q.x += 105 * dt; if (q.x > 176) { q.fini = true; for (let i = 0; i < onglets; i++) { courbes[i].push(q.v); if (courbes[i].length > 14) courbes[i].shift(); } } }
          for (let i = ticks.length - 1; i >= 0; i--) if (ticks[i].fini) ticks.splice(i, 1);
          if (surv >= 2) { surv = 0; lignesVues = lignes; if (kafka) { age = 0; lagVu = lag; } }
          const but = CADRANS[Math.min(2, Math.floor(surv / 0.5))][1]; sonde = vers(sonde, but, dt, 0.09);
        },
        peindre() {
          S.messages('pluie', pluie.map((q) => ({ m: TYPES[q.i][0], x: q.x, y: YT, z: q.z })));
          TYPES.forEach(([, , c], i) => S.peindre('niv' + i, () => { const h = Math.min(H, (niveau[i] / MAX) * H); if (h > 0.3) S.cyl(XT(i), YT, 13, 9.6, h, { c, ton: 'mid' }); }));
          S.messages('ticks', ticks.filter((q) => q.x < 126).map((q) => ({ m: 'tick', x: q.x, y: YK, z: 10 })));
          S.messages('ticks2', ticks.filter((q) => q.x >= 126).flatMap((q) => Array.from({ length: Math.min(3, onglets) }, (_, i) => { const g = Math.min(1, (q.x - 126) / 26); return { m: 'tick', x: q.x, y: YK + (YE(i) + 8 - YK) * g, z: 10 }; })));
          S.bouger('presse', [0, 0, -3 * Math.sin(Math.PI * clic)]); S.bouger('sonde', [sonde, 0, 0]); S.deplacer('sonde', [sonde, YS - 8, 34]);
          const v = [kafka ? 0.8 : 0.05, Math.min(0.95, lagVu / 60000), (lignesVues % 10000) / 10000];
          v.forEach((a, i) => { mesure[i] = a; const an = -2.2 + a * 4.4, x = CADRANS[i][1]; S.noeuds['aig' + i].setAttribute('d', window.ISO_KIT.lineOnTop([x, YS], [x + 10.5 * Math.sin(an), YS - 10.5 * Math.cos(an)], 15.2, S.P)); });
          for (let i = 0; i < 3; i++) {
            const la = i < onglets; S.opacite('ecran' + i, la ? 1 : 0.22); S.voir('tag:nav' + i, la); if (!la) { S.noeuds['courbe' + i].innerHTML = ''; courbes[i].length = 0; continue; }
            const p = courbes[i].map((y, j) => S.at([194 - 18 + j * 2.7, YE(i) - 0.4, 18 + Math.min(1, y / 600) * 22]));
            S.noeuds['courbe' + i].innerHTML = p.length > 1 ? `<path class="courbe" d="${window.ISO_KIT.pathOf(p)}"/>` : ''; S.ecrire('nav' + i, 'Onglet ' + (i + 1), `${n(courbes[i].at(-1) || 0)} msg/s`);
          }
          S.allumer('v-kafka', kafka ? 'ok' : 'ko'); S.allumer('v-verrou', flash > 0 ? 'att' : 'ok'); S.ecrire('verrou', 'verrou', flash > 0 ? 'pris par photo()' : 'libre', flash > 0 ? 'att' : '');
          S.ecrire('compt', 'Stats : compteurs en mémoire', `${n(vus.reduce((a, b) => a + b, 0))} depuis le dernier tick`); S.ecrire('photo', 'photo()', `tick : ${n(dernier)} msg/s`);
          S.ecrire('poll', 'thread kafka', kafka ? 'poll()' : 'Kafka muet', kafka ? '' : 'ko');
          const vieux = age > 4; S.ecrire('cad0', 'Broker', vieux ? 'pas de réponse' : 'répond', vieux ? 'ko' : ''); S.ecrire('cad1', 'Lag g_stockage', n(lagVu) + (vieux ? ' (figé)' : ''), vieux ? 'att' : ''); S.ecrire('cad2', 'Lignes SQLite', n(lignesVues));
        },
        mesures: () => [['Reçus de Kafka', `${n(dernier)} msg/s`], ['Envoyés aux onglets', `${onglets} msg/s`], ['Sans agrégation', `${n(dernier * onglets)} msg/s`], ['Âge de la mesure', `${age.toFixed(1).replace('.', ',')} s`]],
        info: () => (!kafka ? "Le tick part toujours, chaque seconde, avec des zéros. Les mesures Kafka restent figées et leur âge augmente : c'est ce qui fait passer la page au rouge."
          : !onglets ? "Plus personne ne regarde, mais live.py continue de lire et de compter." : 'Le calcul est fait une fois ici, pas une fois dans chaque onglet.'),
      };
    },
    pieces: [
      ['Trémie bleue', 'Le thread <code>kafka</code> : <code>poll()</code> dans le groupe <code>dashboard-live</code>, sans commit'],
      ['Colonnes de verre', 'Les compteurs de la classe <code>Stats</code>, remis à zéro chaque seconde. Proportions mesurées le 27/11'],
      ['Presse jaune', '<code>photo()</code> : copie les compteurs dans un tick JSON'],
      ['Bloc à voyant', 'Le <code>Lock</code> : personne ne modifie les compteurs pendant la photo'],
      ['Trois cadrans', 'Le thread <code>surveiller()</code> : broker, lag de <code>g_stockage</code>, lignes SQLite (PostgreSQL et le topic de veille ne sont pas dessinés)'],
      ['Écrans', 'Les onglets React, reliés en WebSocket'],
    ],
    essais: ['Passe à 3 onglets : 3 messages par seconde au lieu de plus de 1 300.', 'Arrête Kafka : pourquoi continuer d’envoyer des ticks ? Regarde « Âge de la mesure ».'],
  });
})();
