/* bluesky.jetstream.v1 et g_stockage : partitions, offsets, commit, lag, rebalance. */
(() => {
  const { PARTITIONS: C, n, figure, vers } = window.Anatomie;
  const PAR_CUBE = 100, NB = 24, PAS = 12, X0 = -128;                 // 24 cubes visibles par rail
  const Y = (p) => (p - 2.5) * 32 - 18, YC = 122, XC = (i) => -132 + i * 47;
  // Débit total du groupe. Mesuré : 1 consumer = 110 msg/s, 3 = 195 (journal, M3). Les autres valeurs sont estimées
  // avec la même courbe : SQLite n'accepte qu'un écrivain à la fois, donc chaque consumer ajouté apporte moins.
  const capacite = (k) => (k ? (110 * k) / (1 + 0.346 * (k - 1)) : 0);
  const SESSION = 45;

  figure({
    id: 'topic', titre: 'Le topic : partitions, lag et rebalance', echelle: '1 cube = 100 messages', vitesses: [1, 4, 10],
    accroche: "Six rails, un par partition. Les cubes arrivent à droite et <b>ne partent jamais quand on les lit</b> : c'est le portique du consumer (l'offset commité) qui avance. Les cubes à sa droite sont le <b>lag</b>.",
    scene: { w: 1200, h: 680, azimuth: 58, headroom: 26, points: [[-205, -112, 0], [205, -112, 0], [-205, 150, -12], [205, 150, -12], [160, -100, 66]] },
    dessiner(S) {
      C.forEach((c, p) => { S.cube('p' + p, c); S.cube('lu' + p, `color-mix(in srgb, ${c} 28%, #fff)`, { ton: 'mid' }); });
      S.socle(-207, 207, -116, 152);
      C.forEach((c, p) => {
        const y = Y(p), b = S.prof(0, y);
        S.groupe(b - 30, () => {
          S.boite(0, y, 0, 296, 19, 8, { r: 1.5 }); S.boite(0, y - 8.6, 8, 296, 1.6, 3.4, { r: 0.5 });
          const g = window.ISO_KIT.topTicks(-140, 144, 6, 5, y + 5.4, 8, [1.8, 3.4], S.P);
          S.svg(window.ISO_KIT.lineSvg(g.minor) + window.ISO_KIT.lineSvg(g.major, { tone: 'mid' }));
          S.trait([-146, y + 9.5, 3.4], [146, y + 9.5, 3.4]);
        });
        S.piece('arr' + p, b - 25, () => { S.boite(0, y - 8, 8, 5, 3, 19); });
        S.couche('l' + p, b - 24);
        S.piece('av' + p, b - 23, () => {                              // le portique : l'offset commité
          S.boite(0, y + 9, 8, 5, 3, 19); S.boite(0, y, 27, 6, 22, 4, { c: '#8b5cf6', ton: 'hi' }); S.vis([[0, y - 7, 31], [0, y + 7, 31]], 0.9);
          S.boite(0, y + 11, 5, 9, 2, 6, { r: 0.6 });
        });
      });
      // à gauche : la suite du journal, gardée 24 h. À droite : l'arrivée
      S.groupe(S.prof(0, 120), () => {
        S.boite(-174, -18, 0, 50, 212, 34, { r: 4, biseau: 1.2 });
        for (let p = 0; p < 6; p++) { S.boite(-148.6, Y(p), 6, 1.2, 17, 17, { r: 0.5, ton: 'mid' }); }
        S.vis([[-192, -116, 34], [-156, -116, 34], [-192, 80, 34], [-156, 80, 34]], 1.6);
        for (let y = -100; y <= 64; y += 8) S.trait([-190, y, 34], [-158, y, 34], 'faint');
      });
      S.groupe(S.prof(160, 90) - 5, () => {
        S.boite(164, Y(0) - 16, 0, 14, 8, 50);
        C.forEach((c, p) => { S.boite(151, Y(p), 34, 7, 8, 6, { r: 1, c }); S.boite(151, Y(p), 40, 10, 11, 16, { r: 1 }); });
        S.boite(164, Y(5) + 16, 0, 14, 8, 50); S.boite(164, -18, 50, 18, 208, 10, { r: 3, c: '#c4b5fd' });
        S.vis(C.map((_, p) => [166, Y(p), 60]), 1.3);
      });
      // les consumers : un pupitre par processus, avec un voyant par partition lue
      for (let i = 0; i < 7; i++) S.piece('c' + i, S.prof(XC(i), YC) + 200, () => {
        S.boite(XC(i), YC, 0, 34, 24, 3, { r: 3, ton: 'lo' }); S.boite(XC(i), YC - 2, 3, 28, 16, 19, { r: 2 });
        S.boite(XC(i), YC - 5, 22, 28, 9, 8, { r: 1.5, c: '#ddd6fe' });
        S.boite(XC(i), YC + 6.4, 6, 22, 1, 12, { r: 0.4 }); S.vis([[XC(i) - 10, YC + 2, 22], [XC(i) + 10, YC + 2, 22]], 0.9);
        S.svg(`<g data-id="lampes${i}"></g>`);
      });
      S.etiquette('prod', [164, -60, 60], 'producer.py', 'écrit à la fin', { lift: 16, dx: 20, c: '#7c3aed' });
      S.etiquette('vieux', [-174, -92, 34], 'Offsets plus anciens', 'gardés 24 h', { lift: 18, c: '#1d4ed8' });
      for (let p = 0; p < 6; p++) S.etiquette('g' + p, [0, Y(p), 31], '—', '', { lift: 9, c: C[p] });
      for (let i = 0; i < 7; i++) S.etiquette('c' + i, [XC(i), YC - 5, 30], 'C' + (i + 1), 'g_stockage', { lift: 8, c: '#7c3aed' });
    },
    simuler(S) {
      const fin = Array(6).fill(2000), commit = Array(6).fill(1950), vue = Array(6).fill(0), pose = Array(6).fill(0);
      let consumers = [1], debit = 440, rebalance = 0, mort = null, plan = [];            // plan[p] = numéro du consumer
      const vivants = () => consumers.filter((c) => !mort || c !== mort.c);
      // Répartition par plages (« range ») : P0+P1 / P2+P3 / P4+P5 avec 3 consumers, comme observé au M3
      const repartir = () => {
        plan = Array(6).fill(null); let p = 0; const k = consumers.length;
        consumers.forEach((c, i) => { const nb = Math.floor(6 / k) + (i < 6 % k ? 1 : 0); for (let j = 0; j < nb; j++) plan[p++] = c; });
      };
      const changer = (f) => { f(); rebalance = 1.2; repartir(); };
      repartir();
      const lag = (p) => fin[p] - commit[p], total = () => fin.reduce((s, _, p) => s + lag(p), 0);
      return {
        boutons: [
          { t: () => '+ 1 consumer', non: () => consumers.length >= 7 || !!mort, f: () => changer(() => { consumers.push([1, 2, 3, 4, 5, 6, 7].find((c) => !consumers.includes(c))); consumers.sort(); }) },
          { t: () => '− 1 (Ctrl+C)', non: () => !consumers.length || !!mort, f: () => changer(() => consumers.pop()) },
          { t: () => 'kill -9', non: () => !consumers.length || !!mort, f: () => { mort = { c: consumers[0], t: SESSION }; } },
          ...[[0, 'Producer arrêté'], [100, '100 msg/s'], [440, '440 msg/s']].map(([v, t]) => ({ t: () => t, on: () => debit === v, f: () => { debit = v; } })),
        ],
        pas(dt) {
          const poids = fin.map((_, p) => 1 + 0.4 * Math.sin(p * 2.1 + fin[0] / 900) ** 2), somme = poids.reduce((a, b) => a + b, 0);
          for (let p = 0; p < 6; p++) fin[p] += debit * dt * (poids[p] / somme);   // réparti presque également, total exact
          if (mort) { mort.t -= dt * 5; if (mort.t <= 0) { const c = mort.c; mort = null; changer(() => { consumers = consumers.filter((x) => x !== c); }); } }
          if (rebalance > 0) { rebalance -= dt; return; }              // pendant le rebalance, personne ne lit
          const actifs = [...new Set(plan)].filter((c) => c && vivants().includes(c)), part = (capacite(actifs.length) / (actifs.length || 1)) * dt;
          for (const c of actifs) {
            const miennes = plan.map((x, p) => (x === c && lag(p) > 0 ? p : -1)).filter((p) => p >= 0);
            for (const p of miennes) commit[p] = Math.min(fin[p], commit[p] + part / miennes.length);
          }
          for (let p = 0; p < 6; p++) { vue[p] = vers(vue[p], Math.max(0, fin[p] / PAR_CUBE - NB + 0.6), dt, 0.12); }
        },
        peindre() {
          for (let p = 0; p < 6; p++) {
            const x = (k) => X0 + (k - vue[p]) * PAS, l = [], total = Math.floor(fin[p] / PAR_CUBE);
            for (let k = Math.max(0, Math.ceil(vue[p] - 0.3)); k < total; k++) {
              const age = (fin[p] / PAR_CUBE - k - 1) * 4, chute = age < 1 && debit ? (1 - age) ** 2 * 24 : 0;
              l.push({ m: (k < Math.floor(commit[p] / PAR_CUBE + 0.01) ? 'lu' : 'p') + p, x: x(k), y: Y(p) - 0.5, z: 8 + chute });
            }
            S.messages('l' + p, l);
            const but = Math.min(144, Math.max(-140, x(commit[p] / PAR_CUBE) - PAS / 2)); pose[p] = but;
            S.bouger('arr' + p, [but, 0, 0]); S.bouger('av' + p, [but, 0, 0]);
            const c = plan[p], mortIci = mort && mort.c === c;
            S.deplacer('g' + p, [but, Y(p), 31]);
            S.ecrire('g' + p, `P${p} · ${rebalance > 0 ? '…' : c ? 'C' + c + (mortIci ? ' mort' : '') : 'personne'} · lag ${n(lag(p))}`, '', mortIci || !c ? 'ko' : lag(p) > 1000 ? 'att' : '');
          }
          for (let i = 0; i < 7; i++) {
            const c = i + 1, la = consumers.includes(c), ko = mort?.c === c, siennes = plan.map((x, p) => (x === c ? p : -1)).filter((p) => p >= 0);
            S.voir('c' + i, la); S.voir('tag:c' + i, la); S.opacite('c' + i, ko ? 0.35 : 1);
            if (!la) continue;
            S.ecrire('c' + i, 'C' + c, ko ? `muet · ${Math.ceil(mort.t)} s` : siennes.length ? siennes.map((p) => 'P' + p).join(' ') : 'inactif', ko ? 'ko' : siennes.length ? '' : 'att');
            S.noeuds['lampes' + i].innerHTML = siennes.map((p, j) => { const [a, b] = S.at([XC(i) - 8.5 + (j % 3) * 8.5, YC + 7, 15 - Math.floor(j / 3) * 5.5]); return `<circle cx="${a}" cy="${b}" r="3.2" fill="${C[p]}" stroke="#2a2140"/>`; }).join('');
          }
        },
        mesures: () => {
          const k = vivants().filter((c) => plan.includes(c)).length;
          return [['Écriture', `${debit} msg/s`], [k === 1 || k === 3 ? 'Lecture max (mesurée)' : 'Lecture max (estimée)', `${n(rebalance > 0 ? 0 : capacite(k))} msg/s`], ['Lag total', n(total())], ['État du groupe', rebalance > 0 ? 'REBALANCE' : consumers.length ? 'STABLE' : 'EMPTY']];
        },
        info: () => (rebalance > 0 ? 'Rebalance : Kafka redistribue les partitions entre les consumers du groupe.'
          : mort ? `C${mort.c} est mort sans prévenir. Kafka attend ${SESSION} s avant de le retirer (accéléré ×5 ici) : ses partitions ne sont lues par personne.`
            : !consumers.length ? 'Plus aucun consumer : les commits sont figés, le lag monte au rythme du producer.'
              : consumers.length === 7 ? '7 consumers pour 6 partitions : un consumer ne reçoit rien. Une partition a un seul lecteur par groupe.'
                : debit > capacite(consumers.length) ? `Le lag monte : ${debit} msg/s arrivent, le groupe en écrit ${n(capacite(consumers.length))}. SQLite n'accepte qu'un écrivain à la fois.`
                  : total() > 700 ? 'Le groupe rattrape son retard.' : 'Le groupe suit le rythme : le lag reste proche de 0.'),
      };
    },
    pieces: [
      ['Un rail', "Une partition. L'ordre n'est garanti que sur un même rail"],
      ['Un cube vif / pâle', 'Pas encore commité / déjà commité par <code>g_stockage</code>'],
      ['Portique violet', "L'offset commité par le groupe sur cette partition"],
      ['Armoire de gauche', 'Les offsets plus anciens, toujours dans Kafka pendant 24 h (<code>retention.ms</code>)'],
      ['Pupitres C1 à C7', 'Des processus <code>consumer.py</code>, avec une lampe par partition lue'],
    ],
    essais: ['Reste à 440 msg/s et monte à 3 consumers : le lag grandit encore. Le goulot est SQLite, pas Kafka.', 'Arrête le producer et regarde les portiques rattraper la fin des rails.', 'Fais un <code>kill -9</code> puis compare avec <code>Ctrl+C</code> : qui prévient Kafka ?', 'Ajoute un 7e consumer.'],
  });
})();
