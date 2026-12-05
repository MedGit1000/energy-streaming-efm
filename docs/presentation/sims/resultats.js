/*
  Simulation « resultats » (diapositive 14) : les résultats de la campagne du 28/11, mis en mouvement.

  Même modèle que « reprise » : scene(k, t) est une fonction pure du temps local de l'étape k, composée
  des étapes précédentes jouées jusqu'au bout. Retour, saut direct et PDF donnent le même dessin.

  Chiffres : docs/STATUS.md et reports/validation-20261128-150331*.
  ponytail: la ligne en écart n'a pas été exportée ; son trait est placé à 71,4 % comme sur l'ancienne
  diapositive statique, et grossi (à l'échelle, il ferait moins d'un centième de pixel).
*/
(() => {
  'use strict';
  const NS = 'http://www.w3.org/2000/svg';
  const W = 1120;
  const WIN = 196285, MARK = 0.714;
  const T = [0, 2.2, 3.9, 1.5, 1.5, 1.9, 2.3];
  const BY = 44, BH = 52;                       // bande des fenêtres
  const LY = [234, 299, 364, 429];              // lignes de la liste (étapes 3 à 6)

  const clamp = (x, a = 0, b = 1) => Math.min(b, Math.max(a, x));
  const seg = (t, a, b) => clamp((t - a) / (b - a));
  const eo = p => 1 - Math.pow(1 - p, 3);
  const eio = p => (p < 0.5 ? 4 * p * p * p : 1 - Math.pow(-2 * p + 2, 3) / 2);
  const fmt = n => String(Math.round(n)).replace(/\B(?=(\d{3})+(?!\d))/g, ' ');

  function rest() {
    return {
      rep: [0, 0, 0], repA: 0,                  // étape 1 : livrées, acceptées, rejetées
      scan: 0, scanA: 0, mark: 0, note: 0,      // étape 2
      hero: [0, 0, 0],
      row: [0, 0, 0, 0], l2: [0, 0, 0, 0],      // étapes 3 à 6 : ligne, puis seconde ligne
      bars: [0, 0], saved: 0, morph: 0
    };
  }

  const STEP = [null,
    (S, t) => {
      S.repA = eo(seg(t, 0, 0.3));
      S.rep = [eo(seg(t, 0.1, 1.0)), eo(seg(t, 0.85, 1.7)), eo(seg(t, 1.3, 2.1))];
    },
    (S, t) => {
      // balayage : ralentit vers l'écart, marque un temps d'arrêt, puis finit le parcours
      S.scanA = seg(t, 0.1, 0.25) * (1 - seg(t, 2.75, 3.0));
      S.scan = t < 1.75 ? MARK * eio(seg(t, 0.2, 1.75)) * 1 : t < 2.05 ? MARK : MARK + (1 - MARK) * eio(seg(t, 2.05, 2.75));
      S.mark = seg(t, 1.72, 1.92);
      S.note = seg(t, 2.0, 2.3);
      S.hero = [seg(t, 3.0, 3.5), seg(t, 3.15, 3.65), seg(t, 3.3, 3.85)];
    },
    (S, t) => { S.row[0] = seg(t, 0, 0.5); S.l2[0] = seg(t, 0.45, 0.95); },
    (S, t) => { S.row[1] = seg(t, 0, 0.5); S.l2[1] = seg(t, 0.45, 0.95); },
    (S, t) => {
      S.row[2] = seg(t, 0, 0.4);
      S.bars = [eo(seg(t, 0.15, 0.75)), eo(seg(t, 0.55, 1.15))];
      S.saved = seg(t, 1.15, 1.45); S.l2[2] = seg(t, 1.25, 1.7);
    },
    (S, t) => { S.row[3] = seg(t, 0, 0.5); S.morph = seg(t, 1.2, 1.75); S.l2[3] = seg(t, 1.3, 1.9); }
  ];

  function scene(k, t) {
    const S = rest();
    for (let j = 1; j <= k; j++) STEP[j](S, j < k ? T[j] : t);
    return S;
  }

  // ---------- DOM ----------
  let E = {}, raf = 0, cur = 0, reduced = false, C = {};
  const cache = new WeakMap();
  function mk(tag, attrs, parent, text) {
    const n = document.createElementNS(NS, tag);
    for (const a in attrs) n.setAttribute(a, attrs[a]);
    if (text != null) n.textContent = text;
    if (parent) parent.appendChild(n);
    return n;
  }
  const setText = (n, s) => { if (cache.get(n) !== s) { n.textContent = s; cache.set(n, s); } };
  const attr = (n, o) => { for (const a in o) n.setAttribute(a, o[a]); };
  // tspans : texte de base en --ink-2, chiffres en --ink et plus gras
  function line(parent, x, y, parts, cls) {
    const t = mk('text', { x, y, class: cls || 'r17' }, parent);
    parts.forEach(p => mk('tspan', p[1] ? { class: p[1] } : {}, t, p[0]));
    return t;
  }

  function build(el) {
    const cs = getComputedStyle(document.documentElement);
    const v = (n, d) => cs.getPropertyValue(n).trim() || d;
    C = { ink: v('--ink', '#0d1b2e'), ink3: v('--ink-3', '#5f6e83'), rule: v('--rule', '#dfe5ed'), brand: v('--ismagi', '#004593'),
      tint: v('--tint', '#eaf1fa'), ok: v('--ok', '#14804f'), alert: v('--alert', '#d13a2a') };
    const svg = mk('svg', { viewBox: '0 0 1120 500', width: 1120, height: 500, 'aria-hidden': 'true' }, el);
    const defs = mk('defs', {}, svg);
    const pat = (id, bg, tick) => {
      const p = mk('pattern', { id, width: 4, height: 8, patternUnits: 'userSpaceOnUse' }, defs);
      mk('rect', { width: 4, height: 8, fill: bg }, p);
      mk('rect', { width: 1, height: 8, fill: tick }, p);
    };
    pat('rs-todo', '#f5f7fa', '#c5cfdc');
    pat('rs-done', C.tint, '#6f93c6');

    // Étape 1 : le rejeu
    E.rep = mk('text', { x: 0, y: 16, class: 'r18' }, svg);
    E.n0 = mk('tspan', { class: 'num' }, E.rep);
    E.t0 = mk('tspan', { class: 'c2' }, E.rep, ' mesures réelles rejouées');
    E.ar = mk('tspan', { class: 'c3' }, E.rep, '   →   ');
    E.n1 = mk('tspan', { class: 'num' }, E.rep);
    E.t1 = mk('tspan', { class: 'c2' }, E.rep, ' acceptées');
    E.dot = mk('tspan', { class: 'ca dot', dx: 26 }, E.rep, '●');
    E.n2 = mk('tspan', { class: 'num', dx: 8 }, E.rep);
    E.t2 = mk('tspan', { class: 'c2' }, E.rep, ' rejetées : puissance manquante');

    // Étape 2 : la bande des 196 285 fenêtres
    mk('rect', { x: 0, y: BY, width: W, height: BH, fill: 'url(#rs-todo)' }, svg);
    E.done = mk('rect', { x: 0, y: BY, height: BH, fill: 'url(#rs-done)' }, svg);
    E.scan = mk('line', { y1: BY - 8, y2: BY + BH + 8, stroke: C.ink, 'stroke-width': 2 }, svg);
    E.mark = mk('g', {}, svg);
    E.markLine = mk('rect', { x: W * MARK - 1, y: BY - 12, width: 2.5, height: BH + 24, fill: C.alert }, E.mark);
    E.markT = mk('text', { x: W * MARK + 9, y: BY - 2, class: 't16 ca w6' }, E.mark, '1 écart');
    E.count = mk('text', { x: 0, y: 124, class: 't16 c2' }, svg);
    E.cN = mk('tspan', { class: 'm ink w6' }, E.count);
    E.cT = mk('tspan', {}, E.count);
    E.idN = mk('tspan', { class: 'm ink w6' }, E.count);
    E.idT = mk('tspan', {}, E.count, ' identiques');
    E.note = mk('text', { x: W, y: 124, class: 't16 c3', 'text-anchor': 'end' }, svg, 'trait grossi : à l’échelle, moins d’un centième de pixel');

    // Le chiffre clé
    E.hero = mk('text', { x: 0, y: 206, class: 'hero' }, svg, '1 écart');
    E.of = mk('text', { x: 318, y: 174, class: 'of' }, svg, 'sur 196 285 fenêtres');
    E.sub = mk('text', { x: 318, y: 204, class: 'r17 c2' }, svg, 'un écart de valeur, pas une fenêtre manquante ; pas encore expliqué');

    // Étapes 3 à 6 : liste réglée
    const rows = [
      ['Pannes',
        [['Arrêt brutal de Spark : '], ['0 perte, 0 écart', 'ink w6'], [' (10 000 livrés, 9 998 acceptés, 2 invalides)']],
        [['Nœud Cassandra arrêté 70 s : '], ['ONE continue, QUORUM refusé', 'ink w6'], [' ; '], ['10 004 / 10 004', 'ink w6'], [' au retour']]],
      ['Défauts injectés',
        [['20 doublons injectés, ', 'ink w6'], ['20 retirés', 'ink w6']],
        [['15 retards injectés : 8 écartés et comptés', 'ink w6'], [' ; 10 fenêtres en écart, dues au watermark']]],
      ['Deux workers', null, null],
      ['La leçon',
        [['En développement : '], ['9 fenêtres fausses sur 204', 'ink w6'], [' (sans clé Kafka)']],
        [['Avec la clé capteur : '], ['204 sur 204 identiques', 'ink w6']]]
    ];
    E.rows = rows.map((r, i) => {
      const y = LY[i], o = { g: mk('g', {}, svg) };
      mk('line', { x1: 0, x2: W, y1: y, y2: y, stroke: i ? C.rule : C.ink, 'stroke-width': i ? 1 : 1.5 }, o.g);
      mk('text', { x: 0, y: y + 27, class: 'lab' }, o.g, r[0]);
      if (r[1]) {
        o.a = mk('g', {}, o.g);
        o.da = mk('circle', { cx: 226, cy: y + 21, r: 4, fill: i === 3 ? C.alert : C.ok }, o.a);
        o.ta = line(o.a, 240, y + 27, r[1]);
        o.b = mk('g', {}, o.g);
        mk('circle', { cx: 226, cy: y + 45, r: 4, fill: C.ok }, o.b);
        line(o.b, 240, y + 51, r[2]);
      }
      return o;
    });
    // Deux workers : deux barres (106,2 s et 74,2 s, échelle commune)
    const y = LY[2], b = E.rows[2], X0 = 330, L = 300;
    b.bars = [[ '1 worker', 106.2 ], [ '2 workers', 74.2 ]].map((d, j) => {
      const yy = y + 21 + 24 * j;
      mk('text', { x: 240, y: yy + 6, class: 't16 c2' }, b.g, d[0]);
      const r = mk('rect', { x: X0, y: yy - 5, height: 10, fill: j ? C.brand : '#b9c4d3' }, b.g);
      const tv = mk('text', { y: yy + 6, class: 't16 m ink w6' }, b.g, String(d[1]).replace('.', ',') + ' s');
      return { r, tv, w: L * d[1] / 106.2 };
    });
    b.saved = mk('rect', { x: X0 + b.bars[1].w + 1, y: y + 40.5, width: L - b.bars[1].w - 1, height: 9, fill: 'none', stroke: C.ink3, 'stroke-width': 1, 'stroke-dasharray': '3 2.5' }, b.g);
    b.right = mk('g', {}, b.g);
    line(b.right, 760, y + 27, [['Batch : 30 % de temps en moins', 'ink w6']], 'r18');
    line(b.right, 760, y + 51, [['flux : 7 % (une partition, processeur partagé)']], 't16 c2');
  }

  function render(S) {
    // rejeu
    E.rep.setAttribute('opacity', S.repA);
    setText(E.n0, fmt(200000 * S.rep[0]));
    setText(E.n1, fmt(196268 * S.rep[1]));
    setText(E.n2, fmt(3732 * S.rep[2]));
    [E.ar, E.n1, E.t1].forEach(n => n.setAttribute('fill-opacity', S.rep[1] > 0 ? Math.min(1, S.rep[1] * 3) : 0));
    [E.dot, E.n2, E.t2].forEach(n => n.setAttribute('fill-opacity', S.rep[2] > 0 ? Math.min(1, S.rep[2] * 3) : 0));

    // bande
    const x = W * S.scan;
    E.done.setAttribute('width', x);
    attr(E.scan, { x1: x, x2: x, opacity: S.scanA });
    E.mark.setAttribute('opacity', S.mark > 0 ? 1 : 0);
    const m = eo(S.mark), mh = (BH + 24) * (S.mark > 0 ? 0.25 + 0.75 * m : 0);
    attr(E.markLine, { y: BY + BH / 2 - mh / 2, height: mh });
    E.markT.setAttribute('opacity', seg(S.mark, 0.4, 1));
    const n = Math.round(WIN * S.scan);
    if (S.scan > 0) {
      setText(E.cN, fmt(n)); setText(E.cT, ' fenêtres comparées une par une au batch · ');
      setText(E.idN, fmt(n - (S.mark > 0 ? 1 : 0)));
      E.idT.setAttribute('fill-opacity', 1);
    } else {
      setText(E.cN, fmt(WIN)); setText(E.cT, ' fenêtres, pas encore comparées'); setText(E.idN, '');
      E.idT.setAttribute('fill-opacity', 0);
    }
    E.note.setAttribute('opacity', S.note);

    // chiffre clé : monte depuis 14 px plus bas
    [E.hero, E.of, E.sub].forEach((el, i) => {
      const p = eo(S.hero[i]);
      attr(el, { opacity: p, transform: 'translate(0 ' + (14 * (1 - p)).toFixed(2) + ')' });
    });

    // liste
    E.rows.forEach((r, i) => {
      const p = eo(S.row[i]);
      attr(r.g, { opacity: p, transform: 'translate(0 ' + (8 * (1 - p)).toFixed(2) + ')' });
      if (r.a) {
        const q = eo(S.l2[i]);
        attr(r.b, { opacity: q, transform: 'translate(0 ' + (i === 3 ? -14 * (1 - q) : 6 * (1 - q)).toFixed(2) + ')' });
      }
    });
    // la leçon : la première ligne passe au second plan quand la correction arrive
    const L3 = E.rows[3];
    L3.ta.setAttribute('class', S.morph > 0.5 ? 'r17 faded' : 'r17');
    L3.da.setAttribute('opacity', 1 - 0.55 * S.morph);
    const b = E.rows[2];
    b.bars.forEach((d, j) => {
      const w = d.w * S.bars[j];
      d.r.setAttribute('width', w);
      attr(d.tv, { x: 330 + 300 + 12, opacity: seg(S.bars[j], 0.6, 1) });   // valeurs alignées après l'échelle
    });
    b.saved.setAttribute('opacity', S.saved);
    b.right.setAttribute('opacity', eo(S.l2[2]));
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

  Deck.registerSim('resultats', {
    steps: 6,
    mount(el, ctx) {
      reduced = !!(ctx && ctx.reduced);
      el.classList.add('sim-resultats');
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
    final() { stop(); cur = 6; render(scene(6, T[6])); },
    enter() {},
    leave() { if (raf) { stop(); render(scene(cur, T[cur])); } }
  });
})();
