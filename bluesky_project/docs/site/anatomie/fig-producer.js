/* producer.py : recevoir, envelopper, choisir la partition, attendre dans la file locale, livrer. */
(() => {
  const { PARTITIONS: C, n, figure, partitionDe, murmur2, unDid, vers } = window.Anatomie;
  const PAR_CUBE = 100, DEBIT = 440;
  const MAX_FILE = 100000, EXPIRE = 300;                               // réglages par défaut de la bibliothèque : 100 000 messages, 5 min
  const Y = (p) => (p - 2.5) * 25, V = 60, PORTE = 104, PAS = 11.5;

  figure({
    id: 'producer', titre: 'producer.py : entrer dans Kafka', echelle: '1 cube = 100 messages', vitesses: [1, 4, 20],
    accroche: "Le message brut reçoit son enveloppe, sa clé <code>did</code> choisit sa partition, puis il <b>attend dans la file locale</b> du producer jusqu'à ce que Kafka l'accepte.",
    scene: { w: 1160, h: 610, azimuth: 60, headroom: 30, points: [[-262, -88, -12], [240, -88, 0], [-262, 88, -12], [240, 88, -12], [-236, 0, 90], [110, -80, 62]] },
    dessiner(S) {
      C.forEach((c, p) => { S.cube('p' + p, c); S.cube('d' + p, c, { croix: true }); });
      S.bille('brut', '#7dd3fc'); S.bille('rejoue', '#fda4af');
      S.socle(-264, 242, -90, 90);
      S.groupe(S.prof(-238, 0), () => { S.antenne(-238, 0, 62); S.boite(-225, 0, 22, 22, 8, 6); });
      S.tapis(S.prof(-150, 0) - 60, -216, -76, 0, 18, 14);
      // la presse : elle pose l'enveloppe
      S.groupe(S.prof(-142, -16), () => { S.boite(-142, -16, 0, 26, 7, 58); S.boite(-142, -16, 0, 34, 12, 4); S.vis([[-155, -12, 4], [-129, -12, 4]], 1); });
      S.couche('tapis', S.prof(-142, 0) - 1);
      S.groupe(S.prof(-142, 14), () => {
        S.piece('belier', 0, () => { S.cyl(-142, 0, 30, 3.2, 26, { pli: 'none' }); S.boite(-142, 0, 26, 17, 15, 5, { c: '#c4b5fd', ton: 'hi' }); });
        S.boite(-142, 16, 0, 34, 12, 4); S.boite(-142, 16, 0, 26, 7, 58);
        S.boite(-142, 0, 56, 32, 44, 12, { r: 3, biseau: 1 }); S.molette(-142, 0, 68, 7, 6);
        S.vis([[-152, 16, 68], [-132, 16, 68], [-152, -16, 68]], 1.4); S.boite(-142, 19.8, 22, 17, 1, 20, { r: 0.4 });
        for (const z of [27, 31, 35, 39]) S.trait([-149, 20.4, z], [-135, 20.4, z]);
      });
      // la tourelle : murmur2(did) % 6
      S.groupe(S.prof(-58, 0) - 10, () => {
        S.cyl(-58, 0, 0, 19, 8); S.svg(window.ISO_KIT.lineSvg(window.ISO_KIT.knurl(-58, 0, 19, 0, 8, 60, S.P), { tone: 'lo' }));
        S.cyl(-58, 0, 8, 16, 5, { ton: 'hi' });
        const r = window.ISO_KIT.radialTicks(-58, 0, 15, 36, 6, 13, [2, 4], S.P);
        S.svg(window.ISO_KIT.lineSvg(r.minor) + window.ISO_KIT.lineSvg(r.major, { tone: 'mid' }));
      });
      C.forEach((c, p) => S.groupe(S.prof(-30, Y(p)) - 50, () => {     // les goulottes, en éventail
        S.prisme([[-44, Y(p) * 0.13 - 1.6], [-4, Y(p) - 7], [-4, Y(p) + 7], [-44, Y(p) * 0.13 + 1.6]], 9, 2, { ton: 'lo' });
        S.boite(-10, Y(p) - 4, 0, 3, 3, 9); S.boite(-10, Y(p) + 4, 0, 3, 3, 9);
      }));
      S.couche('aiguille', S.prof(-58, 0) - 5);
      // six magasins = la file locale, puis la porte du broker, puis les six partitions
      C.forEach((c, p) => {
        S.groupe(S.prof(45, Y(p)) - 40, () => {
          S.boite(45, Y(p), 0, 98, 16, 11, { r: 1.5 }); S.trait([-3, Y(p) + 8, 5], [93, Y(p) + 8, 5]);
          S.boite(45, Y(p) - 7.3, 11, 98, 1.6, 6, { r: 0.5 });
          S.boite(170, Y(p), 0, 124, 17, 11, { r: 1.5 }); S.boite(170, Y(p) - 7.7, 11, 124, 1.6, 3, { r: 0.5 });
          const g = window.ISO_KIT.topTicks(112, 228, 6, 5, Y(p) + 4.4, 11, [2, 3.6], S.P);
          S.svg(window.ISO_KIT.lineSvg(g.minor) + window.ISO_KIT.lineSvg(g.major, { tone: 'mid' }));
          S.boite(229, Y(p), 11, 4, 17, 9, { c }); S.texteDessus(216, Y(p) + 3.4, 11, 'P' + p, 9, 'hi');
        });
        S.couche('l' + p, S.prof(45, Y(p)) - 20);
        S.groupe(S.prof(45, Y(p)) - 19, () => S.boite(45, Y(p) + 7.3, 11, 98, 1.4, 2.4, { r: 0.4 }));
        S.piece('volet' + p, S.prof(45, Y(p)) - 18.5, () => { S.boite(PORTE, Y(p), 11, 3, 17, 13, { c: '#ef4444' }); });
      });
      S.groupe(S.prof(PORTE, -86) - 60, () => { S.boite(PORTE, -80, 0, 14, 9, 42); });
      S.groupe(S.prof(PORTE, 86), () => {
        S.boite(PORTE, 80, 0, 14, 9, 42); S.boite(PORTE, 0, 42, 16, 170, 9, { r: 2, c: '#bfdbfe' });
        S.vis([-76, -50, -25, 0, 25, 50, 76].map((y) => [PORTE, y, 51]), 1.3); S.voyant('v-kafka', PORTE + 5, 85, 47);
      });
      S.couche('sortie', S.prof(PORTE, 86) - 1);
      S.etiquette('jet', [-238, 0, 80], 'Jetstream', 'WebSocket', { lift: 14, c: '#0284c7' });
      S.etiquette('env', [-142, 0, 74], 'envelopper()', 'event_id = sha256(…)', { lift: 20, c: '#7c3aed' });
      S.etiquette('cle', [-58, 0, 13], 'murmur2(did) % 6', '', { lift: 92, c: '#7c3aed' });
      S.etiquette('file', [30, Y(0), 17], 'File locale (RAM)', '0 / 100 000', { lift: 52, dx: 10, c: '#b45309' });
      S.etiquette('kafka', [PORTE, -60, 51], 'bluesky-kafka', 'broker', { lift: 24, dx: 26, c: '#1d4ed8' });
      S.etiquette('log', [190, Y(0), 14], 'bluesky.jetstream.v1', '6 partitions', { lift: 34, dx: 30, c: '#1d4ed8' });
    },
    simuler(S) {
      const q = []; let ws = true, kafka = true, ajout = 0, recus = 0, livres = 0, doublons = 0, file = 0;
      let manques = 0, aRejouer = 0, attente = 0, cles = 0, did = unDid(), saisie = '', aiguille = 0, cible = 0, belier = 0, bloque = 0, panne = 0, expires = 0;
      const nouveau = (dup) => q.push({ x: -214, dup, did: unDid() });
      return {
        boutons: [
          { t: () => (ws ? 'Couper Jetstream' : 'Rétablir Jetstream'), on: () => !ws, f: () => { ws = !ws; if (ws) { attente = 2; } } },
          { t: () => (kafka ? 'Arrêter Kafka' : 'Relancer Kafka'), on: () => !kafka, f: () => { kafka = !kafka; } },
          { champ: 'Teste une clé', valeur: did, f: (v) => { saisie = v.trim(); if (saisie) { did = saisie; cible = partitionDe(did, 6); cles = 3; } } },
        ],
        pas(dt) {
          panne = kafka ? 0 : panne + dt;
          if (panne > EXPIRE) { const e = Math.min(file, DEBIT * dt); file -= e; expires += e; }   // déposés il y a 5 min
          bloque = !kafka && file >= MAX_FILE;
          // --- la source. Après une coupure, cursor = dernier message − 2 s : ces 2 s arrivent une 2e fois
          if (!ws) manques += DEBIT * dt;
          else if (attente > 0) { attente -= dt; manques += DEBIT * dt; if (attente <= 0) { aRejouer = 2 * DEBIT; } }
          else if (!bloque) {
            const presse = aRejouer > 0 || manques > PAR_CUBE;
            ajout += (presse ? 10 : DEBIT / PAR_CUBE) * dt; if (presse) manques += DEBIT * dt;
            if (ajout >= 1) {
              ajout--; recus += PAR_CUBE;
              if (aRejouer > 0) { aRejouer -= PAR_CUBE; doublons += PAR_CUBE; nouveau(true); }
              else { nouveau(false); if (presse) manques -= PAR_CUBE; }
            }
          }
          // --- la file locale : elle se vide si Kafka répond
          if (kafka) { const part = Math.min(file, 9000 * dt); file -= part; livres += part; }
          cles -= dt; belier = Math.max(0, belier - dt * 5);
          const devant = Array(6).fill(Infinity);
          for (const m of q) {
            const v = (aRejouer > 0 || manques > PAR_CUBE) && ws ? V * 1.5 : V;
            if (m.x < -58) {
              if (bloque) continue;
              m.x += v * dt;
              if (m.x > -142 && m.p === undefined) { m.p = partitionDe(m.did, 6); belier = 1; }
              if (m.x >= -58 && cles <= 0) { did = m.did; cible = m.p; }
              if (m.x >= -58) { file += PAR_CUBE; }
            } else {
              const fin = m.x > PORTE - 6 || kafka ? 224 : PORTE - 9;
              m.x = Math.max(m.x, Math.min(m.x + V * dt, fin, m.x < PORTE - 6 ? devant[m.p] - PAS : 999));
              if (m.x > -52 && m.x < 2 && devant[m.p] - PAS < 4 && !kafka) m.fini = true;   // le magasin est plein à l'écran : le compteur continue
              if (m.x >= 223) m.fini = true;
              devant[m.p] = m.x;
            }
          }
          for (let i = q.length - 1; i >= 0; i--) if (q[i].fini) q.splice(i, 1);
          aiguille = vers(aiguille, cible, dt, 0.05);
        },
        peindre() {
          S.messages('tapis', q.filter((m) => m.x < -58).map((m) => ({ m: m.p === undefined ? (m.dup ? 'rejoue' : 'brut') : (m.dup ? 'd' : 'p') + m.p, x: m.x, y: 0, z: 14 })));
          for (let p = 0; p < 6; p++) S.messages('l' + p, q.filter((m) => m.x >= -58 && m.p === p).map((m) => {
            const g = Math.min(1, Math.max(0, (m.x + 48) / 42)); return { m: (m.dup ? 'd' : 'p') + p, x: m.x, y: Y(p) * g, z: 13 - 2 * g, a: m.x > 210 ? (224 - m.x) / 14 : 1 };
          }));
          S.peindre('aiguille', () => {
            const y = Y(aiguille), l = Math.hypot(44, y), a = [44 / l, y / l], b = [-a[1], a[0]];
            const pt = (u, v) => [-58 + a[0] * u + b[0] * v, a[1] * u + b[1] * v];
            S.prisme([pt(-7, -3), pt(15, -1), pt(15, 1), pt(-7, 3)], 13, 2, { ton: 'hi', c: C[cible] });
          });
          S.bouger('belier', [0, 0, -4 * Math.sin(Math.PI * belier)]);
          for (let p = 0; p < 6; p++) S.voir('volet' + p, !kafka);
          S.allumer('v-kafka', kafka ? 'ok' : 'ko');
          S.ecrire('jet', 'Jetstream', !ws ? 'connexion coupée' : attente > 0 ? 'nouvel essai dans 2 s' : aRejouer > 0 ? 'reprise : cursor − 2 s' : 'WebSocket', !ws ? 'ko' : attente > 0 || aRejouer > 0 ? 'att' : '');
          S.ecrire('cle', 'murmur2(did) % 6', `${did.length > 18 ? did.slice(0, 17) + '…' : did} → P${cible}`);
          S.ecrire('file', 'File locale (RAM)', `${n(file)} / 100 000`, bloque ? 'ko' : file > 3000 ? 'att' : '');
          S.ecrire('kafka', 'bluesky-kafka', kafka ? 'broker' : 'arrêté', kafka ? '' : 'ko');
        },
        mesures: () => [['Reçus', n(recus)], ['Livrés', n(livres)], ['Dans la file locale', n(file)], ['Renvoyés en double', n(doublons)], ['Expirés (perdus)', n(expires)], ['Hachage de la clé', String(murmur2(did) & 0x7fffffff)]],
        info: () => (panne > EXPIRE ? "Plus de 5 min d'attente : les plus vieux messages expirent. on_delivery reçoit une erreur, ils sont perdus."
          : bloque ? "File pleine : produce() lève BufferError. Le script attend avec poll(0.5) et ne lit plus Jetstream."
          : !kafka ? "Kafka est arrêté : rien n'est perdu, les messages s'empilent dans la RAM. Un message expire après 5 min d'attente."
            : !ws ? 'Le tapis se vide. Au retour, le script redemandera à partir du dernier time_us, moins 2 s.'
              : aRejouer > 0 ? 'Cubes marqués d’une croix : déjà envoyés. Ils portent le même event_id, le consumer les écartera.'
                : cles > 0 ? `Cette clé ira toujours dans P${cible}, tant que le topic garde 6 partitions.` : 'Même did, même partition : les événements d’un compte restent dans l’ordre.'),
      };
    },
    pieces: [
      ['Billes bleues', 'Le JSON brut reçu par <code>ws.recv()</code>'],
      ['Presse', '<code>envelopper()</code> : ajoute <code>event_id</code>, <code>event_type</code>, <code>event_time</code>, <code>source</code>, <code>version</code>'],
      ['Tourelle', 'Le partitioner <code>murmur2_random</code>. Le calcul affiché est le vrai.'],
      ['Six magasins', 'La file locale de la bibliothèque, en RAM, remplie par <code>produce()</code>'],
      ['Portique bleu', 'Le broker <code>bluesky-kafka</code>. Volets rouges = il ne répond plus'],
      ['Cubes à croix', 'Les doublons créés par la reprise avec <code>cursor</code>'],
    ],
    essais: ['Arrête Kafka, passe en ×20 et attends que la file atteigne 100 000 : le tapis se bloque à son tour. Au bout de 5 min simulées, les plus vieux messages expirent.', 'Coupe Jetstream quelques secondes puis rétablis-le : environ 880 messages arrivent en double (2 s × 440).', 'Tape deux fois la même clé, puis change une seule lettre.'],
  });
})();
