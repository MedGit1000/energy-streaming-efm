/*
  Simulation « reprise » (diapositive 10) : arrêt brutal du driver Spark et reprise sur checkpoint.

  Modèle : chaque étape k est une fonction pure du temps local t (scene(k, t)), composée des étapes
  précédentes jouées jusqu'au bout. go(k) affiche scene(k, fin) ; avancer d'une étape anime t de 0 à la fin.
  Rien n'est stocké entre deux images : retour arrière, saut direct et PDF donnent exactement le même dessin.

  Chiffres de la campagne du 28/11 (reports/validation-20261128-150331*) :
  25 messages/s et un déclenchement toutes les 5 s, donc des micro-lots de 125 messages ; 1 000 messages
  au plus par lot (maxOffsetsPerTrigger) ; driver tué après 90 s (2 250 messages) ; 10 000 livrés,
  9 998 acceptés (lignes invalides aux offsets 6 839 et 6 840), 0 perdu, 10 004 fenêtres = 10 004 attendues.
  Les fenêtres affichées (moyennes sur 5 min) sont calculées sur le vrai fichier source.
  ponytail: positions des lots simplifiées (grille de 125 depuis l'offset 0), une seule requête montrée.
*/
(() => {
  'use strict';
  const NS = 'http://www.w3.org/2000/svg';
  const W = 1120, LOT = 125, TOTAL = 10000, N = TOTAL / LOT;
  const TY = 66, TH = 48;                      // bande Kafka
  const T = [0, 3.9, 3.3, 2.9, 2.6, 3.5];      // durée de chaque étape (s)
  const KILL = 2375, CKPT = 2250;

  const CAP = [
    'Kafka numérote chaque message par son offset. Spark n’a encore rien validé.',
    'Avant chaque micro-lot, Spark note dans HDFS les offsets à lire\u202f; après, il valide le lot\u00a0: c’est le checkpoint.',
    'kill -9\u00a0: le driver meurt avant de valider le lot 19. Kafka continue de tout garder.',
    'Au redémarrage, Spark relit le checkpoint, revient à l’offset 2\u202f250 et rejoue le lot 19.',
    'Même clé, même ligne\u00a0: les fenêtres rejouées remplacent les anciennes. Pas de double compte.',
    'Vue d’ensemble, mesurée sur le cluster complet et comparée au batch\u00a0: rien de perdu, rien en double.'
  ];

  // 4 dernières fenêtres écrites par le lot k (window_start, moyenne en kW), calculées sur la source
  const ROWS = [[["19:24","3,52"],["19:23","3,46"],["19:22","3,40"],["19:21","3,34"]],[["21:29","3,07"],["21:28","3,10"],["21:27","2,79"],["21:26","2,97"]],[["23:34","2,12"],["23:33","1,96"],["23:32","2,10"],["23:31","2,11"]],[["01:39","3,17"],["01:38","3,37"],["01:37","3,40"],["01:36","3,25"]],[["03:44","1,63"],["03:43","1,64"],["03:42","1,64"],["03:41","1,71"]],[["05:49","1,39"],["05:48","1,71"],["05:47","1,79"],["05:46","1,78"]],[["07:54","2,31"],["07:53","1,99"],["07:52","1,59"],["07:51","1,37"]],[["09:59","1,70"],["09:58","1,54"],["09:57","1,91"],["09:56","2,29"]],[["12:04","1,96"],["12:03","1,97"],["12:02","1,97"],["12:01","1,97"]],[["14:09","2,01"],["14:08","2,01"],["14:07","2,01"],["14:06","2,10"]],[["16:14","2,81"],["16:13","2,82"],["16:12","2,82"],["16:11","2,80"]],[["18:19","3,79"],["18:18","4,31"],["18:17","4,84"],["18:16","4,94"]],[["20:24","3,70"],["20:23","3,71"],["20:22","3,87"],["20:21","4,01"]],[["22:29","1,66"],["22:28","1,63"],["22:27","1,61"],["22:26","1,60"]],[["00:34","0,20"],["00:33","0,21"],["00:32","0,23"],["00:31","0,25"]],[["02:39","0,31"],["02:38","0,30"],["02:37","0,28"],["02:36","0,27"]],[["04:44","1,33"],["04:43","1,35"],["04:42","1,36"],["04:41","1,38"]],[["06:49","1,75"],["06:48","2,28"],["06:47","2,72"],["06:46","2,49"]],[["08:54","3,49"],["08:53","3,04"],["08:52","2,59"],["08:51","2,16"]]];

  const TALLY = [
    [10000, 'messages livrés', ''],
    [9998, 'acceptés', '2\u00a0invalides'],
    [0, 'perdu', ''],
    [0, 'écart avec le batch', '']
  ];

  // ---------- outils ----------
  const clamp = (x, a = 0, b = 1) => Math.min(b, Math.max(a, x));
  const seg = (t, a, b) => clamp((t - a) / (b - a));
  const lerp = (a, b, p) => a + (b - a) * p;
  const eo = p => 1 - Math.pow(1 - p, 3);
  const eio = p => (p < 0.5 ? 4 * p * p * p : 1 - Math.pow(-2 * p + 2, 3) / 2);
  const fmt = n => String(Math.round(n)).replace(/\B(?=(\d{3})+(?!\d))/g, '\u202f');
  const range = (a, b) => 'offsets ' + fmt(a) + ' → ' + fmt(b);

  let C = {};                                   // couleurs résolues depuis deck.css
  const hex = h => { h = h.trim().replace('#', ''); return [0, 2, 4].map(i => parseInt(h.slice(i, i + 2), 16)); };
  const mix = (a, b, p) => { const x = hex(a), y = hex(b); return 'rgb(' + x.map((v, i) => Math.round(v + (y[i] - v) * p)).join(',') + ')'; };

  // ---------- étapes ----------
  // Étape 1 : 18 micro-lots, deux lents pour lire la causalité, puis le rythme de croisière
  const LOTS = [];
  for (let k = 1; k <= 18; k++) {
    const s = k === 1 ? 0.3 : k === 2 ? 1.15 : 1.8 + 0.105 * (k - 3);
    LOTS.push({ k, s, d: k === 1 ? 0.8 : k === 2 ? 0.62 : 0.105 });
  }
  const phases = (t, L) => ({ r: seg(t, L.s, L.s + 0.4 * L.d), w: seg(t, L.s + 0.4 * L.d, L.s + 0.7 * L.d), c: seg(t, L.s + 0.7 * L.d, L.s + L.d) });

  function rest() {
    return {
      view: 3125, head: 500, read: 0, commit: null,
      bad: false, badFrom: CKPT, hatch: 0,
      cur: { o: 0, on: 1 }, beam: 1,
      kill: { a: 0, la: 1, text: '' }, arc: { p: 0, a: 1 }, rej: 0,
      spark: { status: 'en attente', mono: 'aucun lot lu', cls: '', dead: 0, shake: 0 },
      pk: [], cross: 0,
      hdfs: { flash: 0, sub: '', alert: 'lot 19\u00a0: aucun commit', alertA: 0, l2: 'dernier offset validé', bigA: 1 },
      rows: { lot: 0, enter: 1, ghost: [0, 0, 0, 0], rep: [0, 0, 0, 0], flash: [0, 0, 0, 0] },
      foot: { text: '', a: 0, b: 0 }, leg: 0,
      tally: [0, 0, 0, 0], ok: 0
    };
  }

  const STEP = [null,
    // 1 · marche normale
    (S, t) => {
      S.head = 500 + 2000 * clamp(t / 3.6);
      let done = 0, act = null, ph = null, wrote = null, lastC = -9;
      for (const L of LOTS) {
        const p = phases(t, L);
        if (p.c >= 1) { done = L.k; lastC = L.s + L.d; }
        if (p.w >= 1) wrote = L;
        if (t >= L.s && p.c < 1) { act = L; ph = p; }
      }
      S.commit = done ? done * LOT : null;
      S.read = act ? (act.k - 1) * LOT + LOT * eio(ph.r) : done * LOT;
      S.cur.o = S.read;
      if (act) {
        if (ph.w > 0 && ph.w < 1) S.pk.push({ k: 'w', p: ph.w });
        if (ph.c > 0 && ph.c < 1) S.pk.push({ k: 'c', p: ph.c });
      }
      if (wrote) {
        const we = wrote.s + 0.7 * wrote.d;
        S.rows.lot = wrote.k;
        S.rows.enter = wrote.k <= 2 ? eo(seg(t, we, we + 0.35)) : 1;
      }
      S.hdfs.flash = 1 - seg(t, lastC, lastC + 0.5);
      S.hdfs.sub = done ? 'lot ' + done + ' validé' : '';
      if (act && act.k <= 2 && ph.c === 0) S.hdfs.sub = 'lot ' + act.k + '\u00a0: offsets notés';
      const sp = S.spark;
      if (act && act.k <= 2) {
        sp.status = ph.w === 0 ? 'lit le lot ' + act.k : ph.c === 0 ? 'écrit le lot ' + act.k + ' dans Cassandra' : 'valide le lot ' + act.k + ' dans HDFS';
        sp.mono = range((act.k - 1) * LOT, act.k * LOT);
      } else if (act) {
        sp.status = 'enchaîne les micro-lots';
        sp.mono = range((act.k - 1) * LOT, act.k * LOT);
      } else if (done) {
        sp.status = 'lot ' + done + ' validé';
        sp.mono = range((done - 1) * LOT, done * LOT);
      } else { sp.status = 'démarre'; }
    },
    // 2 · kill -9
    (S, t) => {
      const tc = 1.2;
      S.head = 2500 + 625 * clamp(t / 3.1);
      const r = seg(t, 0.1, 0.5), w = seg(t, 0.5, 0.8);
      S.read = S.cur.o = CKPT + LOT * eio(r);
      if (w > 0 && w < 1) S.pk.push({ k: 'w', p: w });
      if (t >= 0.8) { S.rows.lot = 19; S.rows.enter = eo(seg(t, 0.8, 1.15)); }
      if (t >= 0.85) {
        const p = Math.min((t - 0.85) / 0.55, (tc - 0.85) / 0.55);
        const dead = t >= tc;
        S.pk.push({ k: 'c', p, red: dead, a: dead ? 1 - seg(t, tc + 0.3, tc + 0.7) : 1 });
      }
      const sp = S.spark;
      sp.mono = range(CKPT, KILL);
      if (t < tc) {
        sp.status = r < 1 ? 'lit le lot 19' : w < 1 ? 'écrit le lot 19 dans Cassandra' : 'valide le lot 19 dans HDFS';
        return;
      }
      S.cross = eo(seg(t, tc, tc + 0.18));
      sp.dead = 1;
      sp.shake = 8 * Math.sin((t - tc) * 52) * Math.exp(-(t - tc) * 7.5);
      sp.status = 'arrêté\u00a0: kill -9'; sp.cls = 'ca';
      sp.mono = 'lot 19 jamais validé';
      S.cur.on = 0;
      S.beam = 0;
      S.bad = true; S.hatch = seg(t, tc, tc + 0.25);
      S.kill.a = 1; S.kill.text = 'kill -9 · non validé';
      S.hdfs.alertA = seg(t, tc + 0.35, tc + 0.7);
    },
    // 3 · redémarrage, rembobinage, rejeu
    (S, t) => {
      S.head = 3125 + 275 * clamp(t / 2.9);
      S.spark.dead = 1 - eo(seg(t, 0.15, 0.6));
      S.cross = 1 - seg(t, 0.1, 0.4);
      const sp = S.spark;
      if (t < 0.15) return;
      sp.cls = 'cs';
      sp.status = 'relancé\u00a0: relit le checkpoint';
      sp.mono = t < 1.0 ? 'lecture dans HDFS' : 'reprise à l’offset 2\u202f250';
      if (t > 0.45 && t < 1.0) S.pk.push({ k: 'r', p: eio(seg(t, 0.45, 1.0)) });
      S.hdfs.flash = t > 0.45 ? 1 - seg(t, 0.45, 1.1) : 0;
      if (t > 1.0) S.hdfs.sub = 'relu par le nouveau driver';
      S.cur.on = seg(t, 1.0, 1.15);
      S.beam = seg(t, 1.0, 1.35);
      S.arc.p = eio(seg(t, 1.05, 1.75));
      S.arc.a = 1 - seg(t, 1.95, 2.25);
      S.cur.o = lerp(KILL, CKPT, eio(seg(t, 1.05, 1.75)));
      S.read = CKPT;
      if (t >= 1.95) {
        const p = eio(seg(t, 1.95, 2.65));
        S.cur.o = S.read = S.badFrom = CKPT + LOT * p;
        sp.status = 'rejoue le lot 19'; sp.cls = '';
        sp.mono = range(CKPT, KILL);
      }
    },
    // 4 · écriture idempotente
    (S, t) => {
      S.head = 3400 + 250 * clamp(t / 2.6);
      if (t > 0.1 && t < 0.4) S.pk.push({ k: 'w', p: seg(t, 0.1, 0.4) });
      if (t > 0.22 && t < 0.52) S.pk.push({ k: 'w', p: seg(t, 0.22, 0.52) });
      const R = S.rows;
      for (let i = 0; i < 4; i++) {
        const a = 0.45 + 0.13 * i;
        R.ghost[i] = seg(t, a, a + 0.36);
        R.rep[i] = eo(seg(t, a + 0.36, a + 0.6));
        R.flash[i] = t >= a + 0.36 ? 1 - seg(t, a + 0.36, a + 1.0) : 0;
      }
      S.foot.text = '129\u00a0fenêtres réécrites, 0\u00a0ligne en plus';
      S.foot.a = seg(t, 1.3, 1.6);
      const sp = S.spark;
      sp.status = 'réécrit le lot 19 dans Cassandra';
      if (t > 1.6 && t < 1.95) S.pk.push({ k: 'c', p: seg(t, 1.6, 1.95) });
      if (t >= 1.6) sp.status = 'valide le lot 19 dans HDFS';
      if (t >= 1.95) {
        S.commit = KILL;
        S.hdfs.flash = 1 - seg(t, 1.95, 2.45);
        S.hdfs.sub = 'lot 19 validé';
        S.hdfs.alertA = 1 - seg(t, 1.95, 2.2);
        S.hatch = 1 - seg(t, 1.95, 2.1);
        S.kill.text = 'kill -9 · lot rejoué';
        sp.status = 'lot 19 validé';
      }
    },
    // 5 · rattrapage, vue d'ensemble, vérification
    (S, t) => {
      const z = eio(seg(t, 0, 1.6));
      S.leg = seg(t, 0, 0.5);
      S.view = lerp(3125, TOTAL, z);
      S.head = lerp(3650, TOTAL, z);
      S.bad = false;
      S.read = S.cur.o = lerp(KILL, TOTAL, eio(seg(t, 0.15, 1.75)));
      const c = lerp(KILL, TOTAL, eio(seg(t, 0.3, 1.9)));
      S.commit = c >= TOTAL - 0.5 ? TOTAL : Math.max(KILL, Math.floor(c / LOT) * LOT);
      if (t < 1.3) S.kill.la = 1 - seg(t, 0, 0.15);
      else { S.kill.text = 'kill -9 à 2\u202f375 · reprise à 2\u202f250'; S.kill.la = seg(t, 1.3, 1.6); }
      S.rej = seg(t, 1.7, 2.0);
      if (t > 0.2 && t < 1.85) {
        for (let i = 0; i < 3; i++) {
          const ph = ((t - 0.2) * 2.4 + i / 3) % 1;
          S.pk.push({ k: 'w', p: ph }, { k: 'c', p: (ph + 0.5) % 1 });
        }
      }
      const sp = S.spark;
      if (t < 1.9) { sp.status = 'rattrape le retard'; sp.mono = 'lots de 1\u202f000\u00a0messages au plus'; S.hdfs.sub = 'validé lot après lot'; }
      else {
        sp.status = 'à jour'; sp.cls = 'cok'; sp.mono = 'offset 10\u202f000 validé';
        S.hdfs.sub = ''; S.hdfs.bigA = 1 - seg(t, 1.9, 2.2);
        S.hdfs.l2 = 'dernier offset validé\u00a0: 10\u202f000';
      }
      if (t < 1.6) S.foot.a = 1 - seg(t, 1.4, 1.6);
      else { S.foot.text = '10\u202f004\u00a0fenêtres = 10\u202f004 attendues'; S.foot.a = S.foot.b = seg(t, 1.6, 1.9); }
      for (let i = 0; i < 4; i++) S.tally[i] = seg(t, 1.9 + 0.12 * i, 2.8 + 0.12 * i);
      S.ok = eio(seg(t, 2.8, 3.3));
    }
  ];

  function scene(k, t) {
    const S = rest();
    for (let j = 1; j <= k; j++) {
      S.pk = [];
      STEP[j](S, j < k ? T[j] : t);
    }
    S.capK = k; S.capT = k ? t : 1;
    return S;
  }

  // ---------- DOM ----------
  let root, svg, E = {}, raf = 0, cur = 0, reduced = false;
  const txtCache = new WeakMap();

  function mk(tag, attrs, parent, text) {
    const n = document.createElementNS(NS, tag);
    for (const a in attrs) n.setAttribute(a, attrs[a]);
    if (text != null) n.textContent = text;
    if (parent) parent.appendChild(n);
    return n;
  }
  function setText(n, s) { if (txtCache.get(n) !== s) { n.textContent = s; txtCache.set(n, s); } }
  function attr(n, o) { for (const a in o) n.setAttribute(a, o[a]); }

  function build(el) {
    const cs = getComputedStyle(document.documentElement);
    const v = (name, d) => (cs.getPropertyValue(name).trim() || d);
    C = { ink: v('--ink', '#0d1b2e'), ink2: v('--ink-2', '#4a5a70'), ink3: v('--ink-3', '#8593a6'), rule: v('--rule', '#dfe5ed'),
      sig: v('--signal', '#1f6fd1'), brand: v('--ismagi', '#004593'), ok: v('--ok', '#14804f'), alert: v('--alert', '#d13a2a'),
      tint: v('--tint', '#eaf1fa') };

    svg = mk('svg', { viewBox: '0 0 1120 500', width: 1120, height: 500, 'aria-hidden': 'true' }, el);
    const defs = mk('defs', {}, svg);
    const mask = mk('mask', { id: 'rp-cells', maskUnits: 'userSpaceOnUse', x: 0, y: 0, width: W, height: 500 }, defs);
    E.cells = []; for (let i = 0; i < N; i++) E.cells.push(mk('rect', { fill: '#fff', y: TY, height: TH }, mask));
    const pat = mk('pattern', { id: 'rp-hatch', width: 6, height: 6, patternUnits: 'userSpaceOnUse', patternTransform: 'rotate(45)' }, defs);
    mk('rect', { width: 6, height: 6, fill: '#fbe6e3' }, pat);
    mk('line', { x1: 1, y1: 0, x2: 1, y2: 6, stroke: C.alert, 'stroke-width': 2 }, pat);
    const marker = (id, col) => {
      const m = mk('marker', { id, viewBox: '0 0 10 10', refX: 8.5, refY: 5, markerWidth: 7, markerHeight: 7, orient: 'auto-start-reverse', markerUnits: 'userSpaceOnUse' }, defs);
      mk('path', { d: 'M1.5 1.5 L8.5 5 L1.5 8.5', fill: 'none', stroke: col, 'stroke-width': 1.6, 'stroke-linecap': 'round', 'stroke-linejoin': 'round' }, m);
    };
    marker('rp-arr', C.ink3); marker('rp-arr-s', C.sig);

    // En-tête Kafka
    E.title = mk('text', { x: 0, y: 16, class: 't-title' }, svg);
    mk('tspan', {}, E.title, 'Kafka · partition 0 · ');
    E.count = mk('tspan', { class: 'm cn' }, E.title, '500');
    mk('tspan', { class: 'c2 w4' }, E.title, ' messages reçus');
    E.leg = mk('text', { x: W, y: 16, class: 't16 c3', 'text-anchor': 'end' }, svg);

    // Bande du journal
    const tape = mk('g', {}, svg);
    E.ruler = []; for (let i = 0; i < N; i++) E.ruler.push(mk('rect', { y: TY + TH - 2, height: 2, fill: C.rule }, tape));
    const g = mk('g', { mask: 'url(#rp-cells)' }, tape);
    E.rGrey = mk('rect', { x: 0, y: TY, width: W, height: TH, fill: '#c8d2de' }, g);
    E.rSig = mk('rect', { y: TY, height: TH, fill: C.sig }, g);
    E.rNavy = mk('rect', { y: TY, height: TH, fill: C.brand }, g);
    E.rHatch = mk('rect', { y: TY, height: TH, fill: 'url(#rp-hatch)' }, g);
    E.badBox = mk('rect', { y: TY - 0.75, height: TH + 1.5, fill: 'none', stroke: C.alert, 'stroke-width': 1.5 }, tape);

    E.s0 = mk('text', { x: 0, y: 142, class: 't16 m c3' }, tape, '0');
    E.s1 = mk('text', { x: W, y: 142, class: 't16 m c3', 'text-anchor': 'end' }, tape);
    E.notch = mk('line', { y1: TY - 6, y2: TY + TH + 10, stroke: C.brand, 'stroke-width': 2 }, tape);
    E.notchT = mk('text', { y: 142, class: 't16 m cn w6', 'text-anchor': 'end' }, tape);

    const marker2 = (col, cls) => {
      const o = { g: mk('g', {}, tape) };
      o.line = mk('line', { y1: TY - 10, y2: TY + TH + 4, stroke: col, 'stroke-width': 2 }, o.g);
      o.tri = mk('path', { fill: col }, o.g);
      o.label = mk('text', { y: 44, class: 't16 w6 ' + cls }, o.g);
      return o;
    };
    E.rej = marker2(C.alert, 'ca');
    E.kill = marker2(C.alert, 'm ca');
    E.arc = mk('path', { fill: 'none', stroke: C.sig, 'stroke-width': 1.5, 'marker-end': 'url(#rp-arr-s)', pathLength: 1 }, tape);
    E.cur = marker2(C.sig, 'cs');

    // Liens
    E.beam = mk('path', { fill: 'none', stroke: C.sig, 'stroke-width': 1.5, 'marker-end': 'url(#rp-arr-s)', pathLength: 1 }, svg);
    mk('path', { d: 'M402 272 H312', fill: 'none', stroke: C.ink3, 'stroke-width': 1.25, 'marker-end': 'url(#rp-arr)' }, svg);
    mk('path', { d: 'M718 272 H790', fill: 'none', stroke: C.ink3, 'stroke-width': 1.25, 'marker-end': 'url(#rp-arr)' }, svg);
    E.pk = []; for (let i = 0; i < 8; i++) E.pk.push(mk('circle', { r: 5, cy: 272 }, svg));
    E.cross = mk('path', { d: 'M342 266 L354 278 M354 266 L342 278', stroke: C.alert, 'stroke-width': 2.5, 'stroke-linecap': 'round' }, svg);

    // HDFS
    const h = mk('g', {}, svg);
    mk('line', { x1: 0, x2: 300, y1: 190, y2: 190, stroke: C.ink, 'stroke-width': 1.5 }, h);
    mk('text', { x: 0, y: 216, class: 't-title' }, h, 'HDFS · checkpoint');
    E.l2 = mk('text', { x: 0, y: 246, class: 't16 c2' }, h);
    E.big = mk('text', { x: 0, y: 304, class: 'big m' }, h);
    E.sub = mk('text', { x: 0, y: 334, class: 't16 c2' }, h);
    E.alert = mk('text', { x: 0, y: 362, class: 't16 ca w6' }, h);

    // Spark
    E.spark = mk('g', {}, svg);
    E.ruleL = mk('line', { y1: 190, y2: 190, 'stroke-width': 1.5 }, E.spark);
    E.ruleR = mk('line', { y1: 190, y2: 190, 'stroke-width': 1.5 }, E.spark);
    E.sTitle = mk('text', { x: 410, y: 216, class: 't-title' }, E.spark, 'Spark · driver');
    E.status = mk('text', { x: 410, y: 246, class: 't18' }, E.spark);
    E.smono = mk('text', { x: 410, y: 276, class: 't16 m c2' }, E.spark);

    // Cassandra
    const c = mk('g', {}, svg);
    mk('line', { x1: 800, x2: W, y1: 190, y2: 190, stroke: C.ink, 'stroke-width': 1.5 }, c);
    mk('text', { x: 800, y: 216, class: 't-title' }, c, 'Cassandra · windows_by_day');
    mk('text', { x: 800, y: 246, class: 't16 c2' }, c, 'clé\u00a0: run, compteur, jour, window_start');
    E.rows = [];
    for (let i = 0; i < 4; i++) {
      const y = 284 + 28 * i;
      const r = { g: mk('g', {}, c) };
      mk('line', { x1: 800, x2: W, y1: y + 9.5, y2: y + 9.5, stroke: C.rule, 'stroke-width': 1 }, c);
      r.tint = mk('rect', { x: 794, y: y - 19, width: W - 794, height: 27, fill: C.tint }, r.g);
      r.body = mk('g', {}, r.g);
      r.t = mk('text', { x: 800, y, class: 't17 m w6' }, r.body);
      r.m = mk('text', { x: 866, y, class: 't17 m' }, r.body);
      r.lot = mk('text', { x: 958, y, class: 't16 m c3' }, r.body);
      r.st = mk('text', { x: W, y, class: 't16', 'text-anchor': 'end' }, r.g);
      r.ghost = mk('g', {}, r.g);
      r.gt = mk('text', { x: 800, y, class: 't17 m w6 cs' }, r.ghost);
      r.gm = mk('text', { x: 866, y, class: 't17 m cs' }, r.ghost);
      r.gl = mk('text', { x: 958, y, class: 't16 m c3' }, r.ghost);
      E.rows.push(r);
    }
    E.empty = mk('text', { x: 800, y: 284, class: 't16 c3' }, c, 'aucune ligne');
    E.foot = mk('text', { x: 800, y: 400, class: 't16 w6' }, c);
    E.foot2 = mk('text', { x: 800, y: 422, class: 't16 c3' }, c, 'une par minute, plus 4\u00a0en bordure');

    // Bilan
    E.tg = mk('g', {}, svg);
    mk('line', { x1: 0, x2: 760, y1: 364, y2: 364, stroke: C.rule, 'stroke-width': 1 }, E.tg);
    E.okRule = mk('line', { x1: 0, y1: 364, y2: 364, stroke: C.ok, 'stroke-width': 2 }, E.tg);
    E.tally = TALLY.map((d, i) => {
      const x = 200 * i;
      const o = { g: mk('g', {}, E.tg) };
      o.n = mk('text', { x, y: 406, class: 'tally m' }, o.g);
      o.l = mk('text', { x, y: 431, class: 't16 c2' }, o.g, d[1]);
      if (d[2]) mk('tspan', { class: 'c3' }, o.l, ' · ' + d[2]);
      return o;
    });

    // Légende
    E.cap = mk('text', { x: 0, y: 490, class: 'cap' }, svg);
  }

  const X = (S, o) => o / S.view * W;
  const cx = (S, o) => clamp(X(S, o), 7, W - 7);
  const tri = x => 'M' + (x - 6) + ' 49 L' + (x + 6) + ' 49 L' + x + ' 58 Z';

  function placeMarker(m, x, a, text, side) {
    m.g.setAttribute('opacity', a);
    if (a <= 0) return;
    attr(m.line, { x1: x, x2: x });
    m.tri.setAttribute('d', tri(x));
    setText(m.label, text);
    const left = side === 'left' && x > 70;
    attr(m.label, { x: left ? x - 10 : x + 10, 'text-anchor': left ? 'end' : 'start' });
  }

  function render(S) {
    // Kafka
    setText(E.count, fmt(Math.floor(S.head / 25) * 25));
    for (let i = 0; i < N; i++) {
      const x0 = X(S, i * LOT), x1 = X(S, (i + 1) * LOT), gap = Math.min(3, (x1 - x0) * 0.22);
      const f = clamp((S.head - i * LOT) / LOT);
      const vis = x0 < W;
      attr(E.cells[i], { x: x0, width: vis ? x1 - x0 - gap : 0, y: TY + TH * (1 - f), height: TH * f });
      attr(E.ruler[i], { x: x0, width: vis ? x1 - x0 - gap : 0 });
    }
    const gapAt = Math.min(3, X(S, LOT) * 0.22);
    const cm = S.commit || 0;
    attr(E.rNavy, { x: 0, width: X(S, cm) });
    attr(E.rSig, { x: X(S, cm), width: Math.max(0, X(S, S.read) - X(S, cm)) });
    const hs = Math.max(CKPT, S.badFrom);
    attr(E.rHatch, { x: X(S, hs), width: Math.max(0, X(S, KILL) - X(S, hs)), opacity: S.bad ? S.hatch : 0 });
    attr(E.badBox, { x: X(S, CKPT) - 0.75, width: X(S, KILL) - X(S, CKPT) - gapAt + 1.5, opacity: S.bad ? S.hatch : 0 });

    // repère du checkpoint
    const nx = cx(S, cm);
    E.notch.setAttribute('opacity', S.commit ? 1 : 0);
    E.notchT.setAttribute('opacity', S.commit ? 1 : 0);
    if (S.commit) {
      attr(E.notch, { x1: nx, x2: nx });
      const s = fmt(S.commit);
      setText(E.notchT, s);
      E.notchT.setAttribute('x', Math.max(nx - 7, s.length * 9.8));
    }
    E.s0.setAttribute('opacity', (S.commit && nx < 90) || (S.cur.on && X(S, S.cur.o) < 30) ? 0 : 1);
    setText(E.s1, fmt(Math.round(S.view / 125) * 125));
    E.s1.setAttribute('opacity', S.commit && nx > W - 140 ? 0 : 1);

    placeMarker(E.kill, cx(S, KILL), S.kill.a, S.kill.text, 'right');
    E.kill.label.setAttribute('opacity', S.kill.la);
    placeMarker(E.rej, cx(S, 6839.5), S.rej, '2\u00a0lignes invalides', 'right');
    const ax1 = cx(S, KILL), ax2 = cx(S, CKPT);
    attr(E.arc, { d: 'M' + ax1 + ' 47 C' + ax1 + ' 26 ' + (ax2 + 3) + ' 26 ' + (ax2 + 2) + ' 46', 'stroke-dasharray': S.arc.p + ' 1', opacity: S.arc.p > 0 ? S.arc.a : 0, 'marker-end': S.arc.p > 0.97 ? 'url(#rp-arr-s)' : 'none' });
    const c = cx(S, S.cur.o);
    placeMarker(E.cur, c, S.cur.on, 'Spark', 'left');

    // lien Kafka → Spark
    attr(E.beam, { d: 'M' + c + ' ' + (TY + TH + 8) + ' V166 H560 V185', 'stroke-dasharray': S.beam + ' 1', opacity: S.beam > 0 ? 1 : 0, 'marker-end': S.beam > 0.97 ? 'url(#rp-arr-s)' : 'none' });

    // paquets
    E.pk.forEach((n, i) => {
      const p = S.pk[i];
      if (!p) { n.setAttribute('opacity', 0); return; }
      const x = p.k === 'w' ? 722 + 64 * p.p : p.k === 'c' ? 398 - 82 * p.p : 316 + 82 * p.p;
      attr(n, { cx: x, fill: p.red ? C.alert : p.k === 'c' ? C.brand : C.sig, opacity: p.a == null ? 1 : p.a });
    });
    E.cross.setAttribute('opacity', S.cross);

    // HDFS
    if (S.commit) { setText(E.big, fmt(S.commit)); E.big.setAttribute('class', 'big m'); E.big.style.fill = mix(C.ink, C.sig, S.hdfs.flash); }
    else { setText(E.big, 'aucun'); E.big.setAttribute('class', 'big none'); E.big.style.fill = ''; }
    setText(E.sub, S.hdfs.sub);
    setText(E.l2, S.hdfs.l2);
    E.big.setAttribute('opacity', S.hdfs.bigA);
    setText(E.alert, S.hdfs.alert);
    E.alert.setAttribute('opacity', S.hdfs.alertA);

    // Spark
    const sp = S.spark, d = sp.dead;
    E.spark.setAttribute('transform', 'translate(' + sp.shake.toFixed(2) + ' 0)');
    const rc = d > 0 ? mix(C.ink, C.alert, d) : C.ink;
    attr(E.ruleL, { x1: 410 - 4 * d, x2: 560 - 11 * d, stroke: rc });
    attr(E.ruleR, { x1: 560 + 11 * d, x2: 710 + 4 * d, stroke: rc });
    E.sTitle.style.fill = rc;
    setText(E.status, sp.status);
    E.status.setAttribute('class', 't18 w5 ' + sp.cls);
    setText(E.smono, sp.mono);

    // Cassandra
    const R = S.rows;
    E.empty.setAttribute('opacity', R.lot ? 0 : 1);
    E.rows.forEach((r, i) => {
      if (!R.lot) { r.g.setAttribute('opacity', 0); return; }
      const row = ROWS[R.lot - 1][i];
      r.g.setAttribute('opacity', R.enter);
      const g = R.ghost[i], out = seg(g, 0, 0.5), inn = eo(seg(g, 0.5, 1)), live = R.rep[i] > 0 || g === 0;
      r.body.setAttribute('opacity', live ? 1 : 1 - out);
      r.body.setAttribute('transform', 'translate(0 ' + (live ? -7 * (1 - R.enter) : -9 * eo(out)).toFixed(2) + ')');
      setText(r.t, row[0]); setText(r.m, row[1] + '\u202fkW'); setText(r.lot, 'lot ' + R.lot);
      setText(r.gt, row[0]); setText(r.gm, row[1] + '\u202fkW'); setText(r.gl, 'lot ' + R.lot);
      const fl = Math.max(R.flash[i], R.lot <= 2 || R.lot === 19 ? (1 - R.enter) : 0);
      r.tint.setAttribute('opacity', fl);
      r.t.style.fill = R.flash[i] > 0 ? mix(C.ink, C.sig, R.flash[i]) : '';
      r.ghost.setAttribute('opacity', g > 0 ? inn * (1 - R.rep[i]) : 0);
      r.ghost.setAttribute('transform', 'translate(0 ' + (10 * (1 - inn)).toFixed(2) + ')');
      if (R.rep[i] > 0) { setText(r.st, 'remplacée'); r.st.setAttribute('class', 't16 w6 cok'); r.st.setAttribute('opacity', R.rep[i]); }
      else { setText(r.st, 'écrite'); r.st.setAttribute('class', 't16 c3'); r.st.setAttribute('opacity', 1); }
    });
    setText(E.foot, S.foot.text);
    E.foot.setAttribute('opacity', S.foot.a);
    E.foot.setAttribute('class', 't16 w6 ' + (S.foot.text.startsWith('10') ? '' : 'cn'));
    E.foot2.setAttribute('opacity', S.foot.b);
    // échelle explicite : extrait aux étapes 0 à 4, vue d'ensemble à l'étape 5
    const lg = S.leg < 0.5;
    setText(E.leg, lg ? 'extrait du journal\u00a0: offsets 0 à 3\u202f125 · 1 case = 125\u00a0messages' : 'vue d’ensemble du rejeu\u00a0: offsets 0 à 10\u202f000 · 1 case = 125\u00a0messages');
    E.leg.setAttribute('opacity', Math.abs(S.leg - 0.5) * 2);

    // Bilan
    const any = S.tally.some(v => v > 0);
    E.tg.setAttribute('opacity', any ? 1 : 0);
    E.tally.forEach((o, i) => {
      const p = S.tally[i];
      o.g.setAttribute('opacity', eo(p));
      o.g.setAttribute('transform', 'translate(0 ' + (10 * (1 - eo(p))).toFixed(2) + ')');
      setText(o.n, fmt(TALLY[i][0] * eo(p)));
    });
    E.okRule.setAttribute('x2', 760 * S.ok);

    // Légende : l'ancienne sort, la nouvelle entre
    const k = S.capK, t = S.capT;
    if (k > 0 && t < 0.16) {
      setText(E.cap, CAP[k - 1]);
      attr(E.cap, { opacity: 1 - t / 0.16, transform: 'translate(0 ' + (-6 * t / 0.16).toFixed(2) + ')' });
    } else {
      setText(E.cap, CAP[k]);
      const p = k > 0 ? eo(seg(t, 0.16, 0.5)) : 1;
      attr(E.cap, { opacity: p, transform: 'translate(0 ' + (8 * (1 - p)).toFixed(2) + ')' });
    }
  }

  function stop() { if (raf) cancelAnimationFrame(raf); raf = 0; }
  function play(k) {
    stop();
    let t0 = null;
    const tick = now => {
      if (t0 === null) t0 = now;
      const t = Math.min((now - t0) / 1000, T[k]);
      render(scene(k, t));
      raf = t < T[k] ? requestAnimationFrame(tick) : 0;
    };
    raf = requestAnimationFrame(tick);
  }

  Deck.registerSim('reprise', {
    steps: 5,
    mount(el, ctx) {
      root = el;
      reduced = !!(ctx && ctx.reduced);
      el.classList.add('sim-reprise');
      build(el);
      render(scene(0, 0));
    },
    go(step, opts) {
      stop();
      const forward = step === cur + 1;
      cur = step;
      if (forward && !(opts && opts.instant) && !reduced) { render(scene(step, 0)); play(step); }
      else render(scene(step, T[step]));
    },
    final() { stop(); cur = 5; render(scene(5, T[5])); },
    enter() {},
    leave() { if (raf) { stop(); render(scene(cur, T[cur])); } }
  });
})();
