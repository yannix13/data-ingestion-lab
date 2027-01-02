/* consumer.py : écrire dans SQLite, puis commiter. Et ce qui arrive si le script meurt entre les deux. */
(() => {
  const { PARTITIONS: C, n, figure, vers } = window.Anatomie;
  const NB = 12, X = (k) => -150 + k * 25, YR = 34, YB = -40, ROSE = 192;
  const hash = (k) => ((Math.imul(k + 7, 2654435761) >>> 0).toString(16) + '0000').slice(0, 4);   // un event_id factice, mais stable

  figure({
    id: 'stockage', titre: 'consumer.py : écrire, puis commiter', echelle: '1 cube = 1 message', vitesses: [1, 3],
    accroche: "Le consumer copie chaque message dans SQLite, <b>puis</b> dit à Kafka où il en est. Tue-le entre les deux gestes et regarde ce qui se passe selon l'ordre choisi.",
    scene: { w: 1160, h: 600, azimuth: 60, headroom: 40, points: [[-185, -84, 0], [225, -84, 0], [-185, 98, -12], [225, 98, -12], [-160, -66, 58]] },
    dessiner(S) {
      S.cube('msg', C[0], { t: 13 }); S.cube('copie', '#a78bfa', { t: 13 }); S.cube('double', '#cbd5e1', { t: 13, croix: true });
      S.socle(-187, 227, -86, 100);
      // l'armoire SQLite : un casier par event_id
      S.groupe(S.prof(0, -70) - 220, () => {
        S.boite(-12, YB, 0, 310, 34, 10, { r: 2, biseau: 1 }); S.boite(-12, YB - 14, 10, 310, 5, 42, { r: 1 });
        S.vis([[-160, YB - 14, 52], [-12, YB - 14, 52], [136, YB - 14, 52]], 1.1);
        for (let k = 0; k < NB; k++) S.texteFace(X(k), YB + 17.2, 2.4, '', 5);
      });
      for (let k = 0; k <= NB; k++) S.groupe(S.prof(X(k) - 12.5, YB) - 60, () => S.boite(X(k) - 12.5, YB, 10, 2.4, 30, 26, { r: 0.6, c: '#ddd6fe', ton: 'mid' }));
      for (let k = 0; k < NB; k++) S.couche('casier' + k, S.prof(X(k), YB) - 60);
      S.couche('noms', S.prof(0, YB) - 50 + 60);
      // le rail : la partition P0, et sa réglette de commit
      S.groupe(S.prof(0, YR) - 100, () => {
        S.boite(-12, YR, 0, 310, 24, 10, { r: 2 }); S.boite(-12, YR - 11, 10, 310, 1.8, 3, { r: 0.5 });
        S.boite(-12, 64, 0, 310, 16, 5, { r: 1.5 }); S.vis([[-163, 64, 5], [139, 64, 5]], 1.2);
        const g = window.ISO_KIT.topTicks(-162.5, 137.5, 12.5, 2, 56.6, 5, [2.6, 5], S.P); S.svg(window.ISO_KIT.lineSvg(g.minor) + window.ISO_KIT.lineSvg(g.major, { tone: 'mid' }));
      });
      S.couche('rail', S.prof(0, YR) - 80); S.couche('offsets', S.prof(0, YR) - 79);
      S.groupe(S.prof(ROSE, -30), () => {                             // le bac des doublons ignorés
        S.boite(ROSE, YB, 0, 40, 40, 4, { r: 2 }); S.boite(ROSE, YB - 19, 4, 40, 2.4, 14); S.boite(ROSE - 19, YB, 4, 2.4, 36, 14);
      });
      S.couche('bac', S.prof(ROSE, -30) + 1);
      S.groupe(S.prof(ROSE, -30) + 2, () => { S.boite(ROSE, YB + 19, 4, 40, 2.4, 9); S.boite(ROSE + 19, YB, 4, 2.4, 40, 9); });
      // le robot : consumer.py
      S.piece('robot-ar', S.prof(0, YR) - 90, () => { S.boite(0, YR - 17, 0, 9, 7, 40); S.boite(0, YR - 17, 0, 16, 10, 3, { ton: 'lo' }); });
      S.couche('vol', S.prof(0, YR) - 70);
      S.piece('robot-av', S.prof(0, YR) + 130, () => {
        S.boite(0, YR + 17, 0, 16, 10, 3, { ton: 'lo' }); S.boite(0, YR + 17, 3, 9, 7, 37);
        S.boite(0, 6, 40, 14, 104, 8, { r: 2, c: '#a78bfa', ton: 'hi' }); S.boite(0, YR + 4, 48, 20, 20, 13, { r: 3 });
        S.vis([[0, YB, 48], [0, YB + 30, 48], [0, YR + 20, 48]], 1.2); S.molette(0, YR + 4, 61, 5, 4); S.boite(0, YR + 14.6, 51, 14, 1, 7, { r: 0.4 });
        S.voyant('v-robot', 0, YR + 15.4, 54.5);
      });
      S.piece('curseur', S.prof(0, 64) - 40, () => { S.boite(0, 64, 5, 8, 20, 6, { c: '#10b981', ton: 'hi' }); S.boite(0, 64, 11, 3, 14, 5); S.vis([[0, 58, 16], [0, 70, 16]], 0.8); });
      S.etiquette('sql', [100, YB - 14, 52], 'SQLite : evenements', 'event_id PRIMARY KEY', { lift: 22, c: '#6d28d9' });
      S.etiquette('rejet', [ROSE, YB, 18], 'INSERT OR IGNORE', '0 ignoré', { lift: 34, c: '#64748b' });
      S.etiquette('robot', [0, YR + 4, 65], 'consumer.py', '', { lift: 16, c: '#7c3aed' });
      S.etiquette('p0', [140, YR + 12, 5], 'Partition P0', '', { lift: -34, dx: 74, c: C[0] });
      S.etiquette('commit', [0, 72, 11], 'offset commité', '', { lift: -62, c: '#047857' });
    },
    simuler(S) {
      let base = 16173, bonOrdre = true, ordre = true, arme = false, casiers, perdus = 0, ignores = 0, inseres = 0;
      let k, commit, phase, t, robot, curseur = 0, vol = null, bac = 0, mort = false, incident = '';
      const page = () => { casiers = Array(NB).fill(null); k = 0; commit = 0; aller('aller'); robot = X(0); };
      const aller = (p) => { phase = p; t = 0; };
      const DUREE = { aller: 0.45, lire: 0.35, ecrire: 0.75, commit: 0.5, mort: 2.2, relance: 0.7, fin: 2 };
      page();
      const suite = () => {                                           // l'enchaînement, dans l'ordre choisi
        if (phase === 'aller') return aller('lire');
        if (phase === 'lire' || phase === 'relu') { if (phase === 'lire') incident = ''; ordre = bonOrdre; return aller(ordre ? 'ecrire' : 'commit'); }   // l'ordre est fixé pour tout le message
        const premier = ordre ? 'ecrire' : 'commit';
        if (phase === 'ecrire') { if (casiers[k]) { ignores++; bac++; } else { casiers[k] = 'ok'; inseres++; } vol = null; }
        if (phase === 'commit') commit = k + 1;
        if (phase === premier) { if (arme) { arme = false; mort = true; return aller('mort'); } return aller(ordre ? 'commit' : 'ecrire'); }
        if (phase === 'ecrire' || phase === 'commit') { k++; return aller(k >= NB ? 'fin' : 'aller'); }
        if (phase === 'mort') {                                       // Kafka rend le dernier offset commité
          if (commit > k) { casiers[k] = 'perdu'; perdus++; incident = `Le message ${base + k} ne sera jamais en base : Kafka croit qu'il est traité.`; }
          else incident = `Le message ${base + k} est relu. Son event_id est déjà en base : INSERT OR IGNORE l'écarte.`;
          k = commit; mort = false; return aller('relance');
        }
        if (phase === 'relance') { const garde = incident; if (k >= NB) return aller('fin'); aller('aller'); incident = garde; phase = 'relu'; t = 0; return; }
        if (phase === 'fin') { base += NB; bac = 0; incident = ''; page(); }
      };
      return {
        boutons: [
          { t: () => 'Écrire puis commit', on: () => bonOrdre, f: () => { bonOrdre = true; } },
          { t: () => 'Commit puis écrire', on: () => !bonOrdre, f: () => { bonOrdre = false; } },
          { t: () => (arme ? 'kill -9 au prochain message…' : 'kill -9 entre les deux'), on: () => arme, non: () => mort, f: () => { arme = true; } },
        ],
        pas(dt) {
          t += dt; const but = X(Math.min(k, NB - 1)); robot = vers(robot, but, dt, 0.1);
          curseur = vers(curseur, X(0) - 12.5 + commit * 25, dt, 0.1);
          if (phase === 'ecrire') {                                   // la copie va du rail au casier ; un doublon repart vers le bac
            const a = Math.min(1, t / DUREE.ecrire), e = a * a * (3 - 2 * a), dup = casiers[k];
            vol = dup && a > 0.5 ? { m: 'double', x: but + (ROSE - but) * (a - 0.5) * 2, y: YB + 24, z: 26 } : { m: 'copie', x: but, y: YR + (YB + 2 - YR) * Math.min(1, e * (dup ? 1.6 : 1)), z: 12 + Math.sin(Math.PI * e) * 22 };
          } else if (phase !== 'mort') vol = null;
          if (t >= (DUREE[phase] ?? 1.1)) suite();
        },
        peindre() {
          S.messages('rail', Array.from({ length: NB }, (_, i) => ({ m: 'msg', x: X(i), y: YR, z: 10, a: 1 })));
          for (let i = 0; i < NB; i++) {
            if (casiers[i] === 'perdu') S.peindre('casier' + i, () => { const q = [[-10, -10], [10, -10], [10, 12], [-10, 12]].map(([a, b]) => S.at([X(i) + a, YB + b, 10.2])); S.svg(`<path class="manque" d="${window.ISO_KIT.pathOf(q, true)}"/>`); });
            else if (casiers[i]) { if (!S.noeuds['casier' + i].querySelector('use')) S.noeuds['casier' + i].innerHTML = ''; S.messages('casier' + i, [{ m: 'copie', x: X(i), y: YB + 2, z: 10 }]); }
            else S.noeuds['casier' + i].innerHTML = '';
          }
          if (S.derniereBase !== base) {
            S.derniereBase = base;
            S.peindre('offsets', () => { for (let i = 0; i < NB; i++) S.texteDessus(X(i), 70, 5, '…' + String(base + i).slice(-3), 6, 'hi'); });
            S.peindre('noms', () => { for (let i = 0; i < NB; i++) S.texteFace(X(i), YB + 17.4, 3, hash(base + i), 6, 'hi'); });
          }
          S.messages('vol', vol ? [vol] : []);
          S.messages('bac', Array.from({ length: Math.min(bac, 4) }, (_, i) => ({ m: 'double', x: ROSE - 8 + (i % 2) * 15, y: YB - 6 + Math.floor(i / 2) * 14, z: 4 })));
          for (const id of ['robot-ar', 'robot-av']) { S.bouger(id, [robot, 0, 0]); S.opacite(id, mort ? 0.25 : 1); }
          S.bouger('curseur', [curseur, 0, 0]); S.allumer('v-robot', mort ? 'ko' : 'ok');
          S.deplacer('robot', [robot, YR + 4, 65]); S.deplacer('commit', [curseur, 72, 11]);
          const geste = { aller: 'poll()', lire: 'poll()', relu: 'poll()', ecrire: 'INSERT + base.commit()', commit: 'consumer.commit()', mort: 'kill -9', relance: `reprend à ${base + commit}`, fin: 'suivants…' }[phase];
          S.ecrire('robot', 'consumer.py', geste, mort ? 'ko' : phase === 'relance' ? 'att' : phase === 'ecrire' || phase === 'commit' ? 'ok' : '');
          S.ecrire('commit', 'offset commité', String(base + commit)); S.ecrire('rejet', 'INSERT OR IGNORE', `${ignores} ignoré${ignores > 1 ? 's' : ''}`);
          S.ecrire('p0', 'Partition P0', `offsets ${base} → ${base + NB - 1}`);
        },
        mesures: () => [['Insérés', n(inseres)], ['Doublons ignorés', n(ignores)], ['Messages perdus', n(perdus)], ['Garantie', bonOrdre ? 'at-least-once' : 'at-most-once']],
        info: () => (mort ? (ordre ? "Mort après l'écriture, avant le commit : la base a la ligne, Kafka ne le sait pas." : "Mort après le commit, avant l'écriture : Kafka croit que c'est fait, la base n'a rien.")
          : incident || (bonOrdre ? 'Écrire puis commiter : au pire, un message est relu. event_id évite le doublon en base.' : 'Commiter puis écrire : au pire, un message est perdu, sans aucune erreur affichée.')),
      };
    },
    pieces: [
      ['Rail du bas', "La partition P0. Lire n'enlève rien : le cube reste, on en fait une copie"],
      ['Portique violet', 'Le processus <code>consumer.py</code>'],
      ['Casiers', "La table <code>evenements</code>. Un casier par <code>event_id</code>, donc un seul exemplaire possible (les codes affichés sont factices)"],
      ['Curseur vert', "L'offset commité : le prochain message à lire après un redémarrage"],
      ['Bac de droite', 'Les doublons écartés par <code>INSERT OR IGNORE</code>'],
      ['Case rouge', 'Un message perdu'],
    ],
    essais: ['Fais un <code>kill -9</code> dans chaque ordre et compare « ignorés » et « perdus ».', 'C’est le labo que tu as fait avec <code>--crash-apres</code> et <code>--commit-avant</code>.', 'Question : pourquoi une perte est-elle plus grave ici qu’un doublon ?'],
  });
})();
