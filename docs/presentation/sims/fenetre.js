/*
  Simulation « fenetre » : fenêtre glissante de 5 minutes, moyenne = somme ÷ nombre, alerte au-dessus de 4,31 kW.
  Étapes : 0 axes et seuil · 1 mesures puis première fenêtre · 2 glissement sans alerte ·
           3 même période avec un pic à 10:04 · 4 fenêtres en alerte · 5 retour sous le seuil et (somme, effectif).
  apply(k) dessine l'état final de l'étape k ; ANIM[k] anime depuis l'état k-1 puis finit par apply(k).
*/
(() => {
  'use strict';
  const NS = 'http://www.w3.org/2000/svg';
  const BASE = [2.8, 3.1, 4.2, 3.9, 4.0, 2.9, 2.5, 2.8, 3.3, 3.0];
  const SPIKE = BASE.slice(); SPIKE[4] = 9.0;
  const THR = 4.31, N = 5, WINS = BASE.length - N + 1;

  // Géométrie (px du cadre 1120 × 500)
  const X0 = 66, SL = 62, FWF = SL * N, XR = X0 + SL * 10;
  const YB = 380, K = 280 / 6, CLIP = 6.17;          // axe 0–6 kW, le pic est coupé en haut
  const FT = 84, FB = 446, RX = 820;                 // haut/bas du cadre de fenêtre, colonne de lecture
  const cx = i => X0 + SL * (i + 0.5), sx = i => X0 + SL * i;
  const y = v => YB - Math.min(v, CLIP) * K;
  const fr = (v, d) => v.toFixed(d).replace('.', ',');
  const hh = i => '10:' + String(i).padStart(2, '0');
  const NB = '\u00a0', NN = '\u202f';   // insécable avant « : », fine insécable avant « ; » et entre nombre et unité

  function win(vals, s) {
    let t = 0;
    for (let i = s; i < s + N; i++) t += Math.round(vals[i] * 10);   // dixièmes : pas d'erreur d'arrondi
    const mean = t / 10 / N;
    return { s, sum: t / 10, mean, alert: mean > THR };
  }

  const CAP = [
    'La ligne rouge' + NB + ': le seuil d’alerte, 4,31' + NN + 'kW',
    'Une mesure par minute, puis la fenêtre de 5' + NN + 'minutes' + NB + ': somme ÷ nombre',
    'Chaque minute la fenêtre avance, la moyenne est recalculée' + NB + ': pas d’alerte',
    'Même période, avec un pic de 9,0' + NN + 'kW à 10:04',
    'La fenêtre contient le pic' + NB + ': la moyenne dépasse le seuil, alerte',
    'La moyenne repasse sous le seuil' + NB + ': l’alerte retombe'
  ];
  const STATES = [
    { vals: BASE, bars: false, frame: null, trail: -1 },
    { vals: BASE, bars: true, frame: 0, trail: 0 },
    { vals: BASE, bars: true, frame: 5, trail: 5, tl: true },
    { vals: SPIKE, bars: true, frame: null, trail: -1 },
    { vals: SPIKE, bars: true, frame: 2, trail: 2 },
    { vals: SPIKE, bars: true, frame: 5, trail: 5, tl: true, ins: true }
  ];

  // Easings
  const lin = p => p;
  const eo = p => 1 - Math.pow(1 - p, 3);
  const ei = p => p * p * p;
  const eio = p => p < .5 ? 4 * p * p * p : 1 - Math.pow(-2 * p + 2, 3) / 2;
  const eb = p => { const c = 1.70158, q = p - 1; return 1 + (c + 1) * q * q * q + c * q * q; };

  let E = {}, ctx = {}, vals = BASE, pos = 0, FW = 0, LM = 0, LP = 1, cur = 0, tl = null;
  const H = new Array(10).fill(0);

  function mk(tag, attrs, parent, text) {
    const e = document.createElementNS(NS, tag);
    for (const k in attrs) e.setAttribute(k, attrs[k]);
    if (text != null) e.textContent = text;
    if (parent) parent.appendChild(e);
    return e;
  }
  const op = (e, v) => { e.style.opacity = v; };
  const dy = (e, v) => { if (v) e.setAttribute('transform', 'translate(0 ' + v.toFixed(2) + ')'); else e.removeAttribute('transform'); };

  function build(el) {
    el.textContent = '';
    el.classList.add('sim-fenetre');
    const svg = mk('svg', { viewBox: '0 0 1120 500', width: 1120, height: 500, 'aria-hidden': 'true' }, el);

    // Grille et axes
    const g = mk('g', {}, svg);
    [2, 4, 6].forEach(v => {
      mk('line', { class: 'grid', x1: X0, x2: XR, y1: y(v), y2: y(v) }, g);
      mk('text', { class: 'tick', x: 54, y: y(v) + 6 }, g, v === 6 ? '6' + NN + 'kW' : String(v));
    });
    mk('text', { class: 'tick', x: 54, y: YB + 6 }, g, '0');
    E.kw = mk('text', { class: 'tick', x: 54, y: 432 }, g, 'kW');

    E.frameG = mk('g', {}, svg);
    E.frame = mk('rect', { class: 'frame', y: FT, height: FB - FT }, E.frameG);

    const gb = mk('g', {}, svg);
    E.bars = []; E.vlab = []; E.tlab = [];
    for (let i = 0; i < 10; i++) {
      E.bars.push(mk('rect', { class: 'bar', x: cx(i) - 15, width: 30, y: YB, height: 0 }, gb));
      E.tlab.push(mk('text', { class: 'tlab', x: cx(i), y: 404 }, gb, hh(i)));
      E.vlab.push(mk('text', { class: 'vlab', x: cx(i), y: 432 }, gb, ''));
    }
    mk('line', { class: 'axis', x1: X0, x2: XR, y1: YB, y2: YB }, gb);
    E.brk = mk('g', {}, svg);
    mk('line', { class: 'brk', x1: cx(4) - 18, y1: 118, x2: cx(4) + 18, y2: 108 }, E.brk);
    mk('line', { class: 'brk', x1: cx(4) - 18, y1: 125, x2: cx(4) + 18, y2: 115 }, E.brk);
    E.spk = mk('text', { class: 'spk-l', x: cx(4) - 26, y: 118 }, svg, 'pic' + NB + ': 9,0' + NN + 'kW');

    // Seuil
    mk('line', { class: 'thr', x1: X0, x2: XR, y1: y(THR), y2: y(THR) }, svg);
    mk('text', { class: 'thr-l', x: XR + 10, y: y(THR) - 8 }, svg, 'seuil');
    mk('text', { class: 'thr-l', x: XR + 10, y: y(THR) + 20 }, svg, '4,31' + NN + 'kW');

    // Moyenne de la fenêtre courante, traînée des moyennes, marqueurs d'alerte
    E.mline = mk('line', { class: 'mline' }, svg);
    E.trailG = mk('g', {}, svg);
    E.trail = mk('path', { class: 'trail', d: '' }, E.trailG);
    E.dots = [];
    for (let s = 0; s < WINS; s++) E.dots.push(mk('circle', { class: 'dot', r: 0 }, E.trailG));
    E.brG = mk('g', {}, svg);
    E.brP = mk('path', { class: 'brkt' }, E.brG);
    E.brT = mk('text', { class: 'alab', y: 62 }, E.brG, '');
    E.tl = mk('text', { class: 'tlabel', x: XR + 10, y: y(2.9) - 4 }, svg, 'moyenne');
    mk('tspan', { x: XR + 10, dy: 20 }, E.tl, 'par fenêtre');

    // Lecture de la fenêtre courante
    E.ro = mk('g', {}, svg);
    E.headG = mk('g', {}, E.ro);
    E.head = mk('text', { class: 'head', x: RX, y: 80 }, E.headG, '');
    E.sumG = mk('g', {}, E.ro);
    const st = mk('text', { class: 'sum', x: RX, y: 118 }, E.sumG);
    E.sumN = mk('tspan', { class: 'num' }, st, '18,0');
    mk('tspan', {}, st, NN + 'kW ÷ ');
    E.cntN = mk('tspan', { class: 'num' }, st, '5');
    mk('tspan', {}, st, NN + 'mesures');
    E.meanG = mk('g', {}, E.ro);
    E.meanT = mk('text', { class: 'mean', x: RX - 4, y: 194 }, E.meanG);
    E.meanN = mk('tspan', {}, E.meanT, '3,60');
    mk('tspan', { class: 'unit', dx: 10 }, E.meanT, 'kW');
    E.status = mk('text', { class: 'status ok', x: RX, y: 230 }, E.ro, '');

    E.countG = mk('g', {}, svg);
    E.cnt = mk('text', { class: 'cnt', x: RX, y: 270 }, E.countG, '');

    // Ce que Spark stocke
    E.ins = mk('g', {}, svg);
    mk('line', { class: 'rule', x1: RX, x2: 1120, y1: 300, y2: 300 }, E.ins);
    const h = mk('text', { class: 'ins-h', x: RX, y: 334 }, E.ins, 'Stocké' + NB + ': ');
    mk('tspan', { class: 'ins-pair' }, h, '(somme, nombre)');
    mk('text', { class: 'ins-s', x: RX, y: 366 }, E.ins, 'exemple, deux agrégats partiels' + NB + ':');
    mk('text', { class: 'ins-s', x: RX, y: 390 }, E.ins, '(8' + NN + ';' + NB + '1) et (6' + NN + ';' + NB + '3)');
    mk('text', { class: 'ins-ok', x: RX, y: 426 }, E.ins, '(8 + 6) ÷ (1 + 3) = 3,5' + NN + 'kW');
    mk('text', { class: 'ins-s', x: RX, y: 456 }, E.ins, 'et non (8 + 2) ÷ 2 = 5' + NN + 'kW');

    E.cap = mk('text', { class: 'cap', x: 0, y: 26 }, svg, '');
    E.fx = mk('g', {}, svg);
  }

  // ---------- Dessin ----------
  function drawBars() {
    for (let i = 0; i < 10; i++) {
      const top = y(H[i]);
      E.bars[i].setAttribute('y', top.toFixed(2));
      E.bars[i].setAttribute('height', Math.max(0, YB - top).toFixed(2));
      const inn = FW > 0 && cx(i) > sx(pos) && cx(i) < sx(pos) + FW;
      const spk = vals[i] > CLIP;
      E.bars[i].setAttribute('class', 'bar' + (spk ? ' spk' : inn ? ' in' : ''));
      E.vlab[i].setAttribute('class', 'vlab' + (spk ? ' spk' : inn ? ' in' : ''));
      E.tlab[i].setAttribute('class', 'tlab' + (inn ? ' in' : ''));
    }
    op(E.brk, H[4] > CLIP ? 1 : 0);
  }
  function drawFrame() {
    E.frame.setAttribute('x', sx(pos).toFixed(2));
    E.frame.setAttribute('width', FW.toFixed(2));
  }
  function drawLine() {
    const x1 = sx(pos) + 6;
    E.mline.setAttribute('x1', x1.toFixed(2));
    E.mline.setAttribute('x2', (x1 + (FWF - 12) * LP).toFixed(2));
    E.mline.setAttribute('y1', y(LM).toFixed(2));
    E.mline.setAttribute('y2', y(LM).toFixed(2));
  }
  function drawTrail(upto, frac = 1, rLast = 5.5) {
    const pts = [];
    for (let s = 0; s <= upto; s++) pts.push([cx(s + 4), y(win(vals, s).mean)]);
    if (pts.length > 1 && frac < 1) {
      const a = pts[pts.length - 2], b = pts[pts.length - 1];
      pts[pts.length - 1] = [a[0] + (b[0] - a[0]) * frac, a[1] + (b[1] - a[1]) * frac];
    }
    E.trail.setAttribute('d', pts.length > 1 ? 'M' + pts.map(p => p[0].toFixed(1) + ' ' + p[1].toFixed(1)).join('L') : '');
    for (let s = 0; s < WINS; s++) {
      const d = E.dots[s];
      if (s > upto) { d.setAttribute('r', 0); continue; }
      const w = win(vals, s);
      d.setAttribute('cx', cx(s + 4));
      d.setAttribute('cy', y(w.mean).toFixed(2));
      d.setAttribute('r', Math.max(0, s === upto ? rLast : 5.5).toFixed(2));
      d.setAttribute('class', 'dot' + (w.alert ? ' al' : ''));
    }
  }
  const header = w => 'Fenêtre de ' + hh(w.s) + ' à ' + hh(w.s + N);   // [début, fin[ comme la diapositive 8
  function setMean(v, al) {
    E.meanN.textContent = fr(v, 2);
    E.meanT.setAttribute('class', 'mean' + (al ? ' al' : ''));
  }
  function setStatus(al) {
    E.status.textContent = al ? 'au-dessus du seuil' + NB + ': alerte' : 'sous le seuil' + NB + ': pas d’alerte';
    E.status.setAttribute('class', 'status ' + (al ? 'al' : 'ok'));
  }
  function setAlert(al) {
    E.frame.setAttribute('class', 'frame' + (al ? ' al' : ''));
    E.mline.setAttribute('class', 'mline' + (al ? ' al' : ''));
  }
  const fen = n => n + NB + (n > 1 ? 'fenêtres' : 'fenêtre');
  function setCount(n, m) {
    E.cnt.textContent = fen(n) + (m > n ? ' sur ' + m : '') + ' en alerte';
  }
  // Accolade au-dessus des minutes de fin des fenêtres en alerte (elles se suivent à partir de 10:04)
  function drawBracket(n, f = 1) {
    const x1 = sx(4) + 6, x2 = Math.max(x1, sx(4) + SL * (n - 1 + f) - 6);
    E.brP.setAttribute('d', 'M' + x1 + ' 80V71H' + x2.toFixed(1) + 'V80');
    E.brT.setAttribute('x', ((x1 + x2) / 2).toFixed(1));
    E.brT.textContent = 'Alerte · ' + fen(n);
  }
  const alertsUpTo = s => { let n = 0; for (let i = 0; i <= s; i++) if (win(vals, i).alert) n++; return n; };

  // État final de l'étape k, sans animation
  function apply(k) {
    E.fx.textContent = '';
    const S = STATES[k];
    vals = S.vals;
    for (let i = 0; i < 10; i++) {
      H[i] = S.bars ? vals[i] : 0;
      E.vlab[i].textContent = fr(vals[i], 1);
      op(E.vlab[i], S.bars ? 1 : 0);
    }
    op(E.kw, S.bars ? 1 : 0);
    pos = S.frame == null ? 0 : S.frame;
    FW = S.frame == null ? 0 : FWF;
    op(E.frameG, S.frame == null ? 0 : 1);
    drawBars(); drawFrame();
    op(E.spk, S.bars && vals[4] > CLIP ? 1 : 0); dy(E.spk, 0);

    const w = S.frame == null ? null : win(vals, S.frame);
    if (w) {
      LM = w.mean; LP = 1; drawLine(); setAlert(w.alert);
      E.head.textContent = header(w);
      E.sumN.textContent = fr(w.sum, 1);
      E.cntN.textContent = '5';
      setMean(w.mean, w.alert); setStatus(w.alert);
    }
    op(E.mline, w ? 1 : 0); op(E.ro, w ? 1 : 0);
    [E.headG, E.sumG, E.meanG, E.status, E.countG, E.cap, E.ins].forEach(e => { op(e, 1); dy(e, 0); });

    op(E.trailG, 1); drawTrail(S.trail);
    const na = alertsUpTo(S.trail);
    drawBracket(Math.max(1, na)); op(E.brG, na ? 1 : 0); dy(E.brG, 0);
    setCount(na, S.trail + 1);
    op(E.countG, vals === SPIKE && S.trail >= 0 ? 1 : 0);
    op(E.tl, S.tl ? 1 : 0);
    op(E.ins, S.ins ? 1 : 0);
    E.cap.textContent = CAP[k];
  }

  // ---------- Moteur d'animation (rAF seulement pendant une étape) ----------
  function play(items, total, k) {
    items.sort((a, b) => a.t - b.t);
    const t0 = performance.now();
    const tick = now => {
      if (!tl) return;
      const t = now - t0;
      for (const it of items) {
        if (it.done || t < it.t) continue;
        const p = it.d ? Math.min(1, (t - it.t) / it.d) : 1;
        it.f(it.e(p));
        if (p >= 1) it.done = true;
      }
      if (t >= total) { tl = null; apply(k); return; }
      tl.raf = requestAnimationFrame(tick);
    };
    tl = { k, raf: requestAnimationFrame(tick) };
  }
  function stop() {
    if (!tl) return;
    cancelAnimationFrame(tl.raf);
    const k = tl.k; tl = null; apply(k);
  }
  function timeline() {
    const items = [];
    const at = (t, d, f, e = eo) => items.push({ t, d, f, e });
    return { items, at };
  }
  // Sortie vers le haut puis entrée par le bas, échange du contenu au milieu
  function roll(e, swap, dist = 12) {
    let done = false;
    return p => {
      if (p < .5) { const q = p / .5; dy(e, -dist * q); op(e, 1 - q); return; }
      if (!done) { done = true; swap(); }
      const q = (p - .5) / .5; dy(e, dist * (1 - q)); op(e, q);
    };
  }
  const pop = e => p => { op(e, Math.min(1, p * 2)); dy(e, 10 * (1 - p)); };
  const caption = (at, k) => at(0, 520, roll(E.cap, () => { E.cap.textContent = CAP[k]; }, 8), lin);

  // La fenêtre glisse de s à s + 1 (1 s par position)
  function move(at, t, s) {
    const a = win(vals, s), b = win(vals, s + 1), n = alertsUpTo(s + 1);
    at(t, 560, p => { pos = s + p; drawFrame(); drawBars(); drawLine(); }, eio);
    at(t, 380, roll(E.headG, () => { E.head.textContent = header(b); }, 8), lin);
    at(t + 160, 440, roll(E.sumG, () => { E.sumN.textContent = fr(b.sum, 1); }), lin);
    at(t + 160, 440, roll(E.meanG, () => { setMean(b.mean, b.alert); setAlert(b.alert); }, 16), lin);
    at(t + 160, 440, p => { LM = a.mean + (b.mean - a.mean) * p; drawLine(); }, eio);
    if (a.alert !== b.alert) at(t + 160, 440, roll(E.status, () => setStatus(b.alert), 8), lin);
    at(t + 600, 340, p => drawTrail(s + 1, Math.min(1, p), 5.5 * p), eb);
    if (b.alert) at(t + 600, 420, p => drawBracket(n, p), eio);
    if (vals === SPIKE) at(t + 600, 420, roll(E.countG, () => setCount(n, s + 2), 10), lin);
  }

  const ANIM = {
    1() {
      const { items, at } = timeline(), w = win(BASE, 0);
      caption(at, 1);
      at(0, 300, p => op(E.kw, p), lin);
      for (let i = 0; i < 10; i++) at(i * 110, 340, p => { H[i] = BASE[i] * p; op(E.vlab[i], Math.min(1, p * 1.4)); drawBars(); });
      at(1350, 650, p => { pos = 0; FW = FWF * p; op(E.frameG, Math.min(1, p * 3)); drawFrame(); drawBars(); }, eio);
      at(1850, 0, () => {
        E.head.textContent = header(w); E.sumN.textContent = '0,0'; E.cntN.textContent = '0';
        setAlert(false); op(E.meanG, 0); op(E.status, 0);
      });
      at(1850, 300, p => op(E.ro, p), lin);
      // Les 5 valeurs de la fenêtre rejoignent la somme, le compteur monte à chaque arrivée
      let acc = 0;
      for (let i = 0; i < N; i++) {
        acc += BASE[i];
        const sum = acc, cnt = i + 1;
        let c = null;
        at(2050 + i * 130, 680, p => {
          if (!c) c = mk('text', { class: 'fly' }, E.fx, fr(BASE[i], 1));
          const x = cx(i) + (RX + 26 - cx(i)) * p, yy = 432 + (118 - 432) * p - Math.sin(Math.PI * p) * 70;
          c.setAttribute('transform', 'translate(' + x.toFixed(1) + ' ' + yy.toFixed(1) + ')');
          op(c, p < .85 ? 1 : (1 - p) / .15);
          if (p >= 1) { c.remove(); E.sumN.textContent = fr(sum, 1); E.cntN.textContent = String(cnt); }
        }, eio);
      }
      at(3380, 650, p => { LM = w.mean; LP = p; op(E.mline, 1); drawLine(); op(E.meanG, Math.min(1, p * 2)); setMean(w.mean * p, false); });
      at(3800, 300, p => { setStatus(false); op(E.status, p); }, lin);
      at(3900, 340, p => drawTrail(0, 1, 5.5 * p), eb);
      play(items, 4300, 1);
    },
    2() {
      const { items, at } = timeline();
      caption(at, 2);
      for (let s = 0; s < WINS - 1; s++) move(at, s * 1000, s);
      at(5000, 400, p => op(E.tl, p), lin);
      play(items, 5450, 2);
    },
    3() {
      const { items, at } = timeline();
      caption(at, 3);
      at(0, 350, p => { const q = 1 - p; [E.frameG, E.mline, E.ro, E.trailG, E.tl].forEach(e => op(e, q)); }, lin);
      at(360, 0, () => { FW = 0; drawFrame(); drawTrail(-1); op(E.trailG, 1); });
      at(380, 380, p => { for (let i = 0; i < 10; i++) { H[i] = BASE[i] * (1 - p); op(E.vlab[i], 1 - p); } drawBars(); }, ei);
      at(770, 0, () => { vals = SPIKE; E.vlab.forEach((t, i) => { t.textContent = fr(SPIKE[i], 1); }); drawBars(); });
      for (let i = 0; i < 10; i++) {
        const t = 800 + i * 90, d = i === 4 ? 700 : 300;
        at(t, d, p => { H[i] = SPIKE[i] * p; op(E.vlab[i], Math.min(1, p * 1.4)); drawBars(); });
      }
      at(1700, 420, pop(E.spk), eb);
      play(items, 2200, 3);
    },
    4() {
      const { items, at } = timeline(), w = win(SPIKE, 0);
      caption(at, 4);
      at(0, 520, p => { pos = 0; FW = FWF * p; op(E.frameG, Math.min(1, p * 3)); drawFrame(); drawBars(); }, eio);
      at(450, 0, () => {
        E.head.textContent = header(w); E.sumN.textContent = fr(w.sum, 1); E.cntN.textContent = '5';
        setMean(0, false); setAlert(false); op(E.status, 0); op(E.mline, 1); LM = w.mean; LP = 0; drawLine();
      });
      at(450, 300, p => op(E.ro, p), lin);
      let flipped = false;
      at(700, 950, p => {
        const v = w.mean * p;
        setMean(v, v > THR);
        LP = Math.min(1, p * 1.4); drawLine();
        if (!flipped && v > THR) { flipped = true; setAlert(true); setStatus(true); op(E.status, 1); }
      });
      at(1650, 0, () => drawBracket(1));
      at(1650, 380, pop(E.brG), eb);
      at(1650, 340, p => drawTrail(0, 1, 5.5 * p), eb);
      at(1650, 0, () => setCount(1, 1));
      at(1650, 380, pop(E.countG), eb);
      move(at, 2000, 0);
      move(at, 3000, 1);
      play(items, 4000, 4);
    },
    5() {
      const { items, at } = timeline();
      caption(at, 5);
      for (let s = 2; s < WINS - 1; s++) move(at, (s - 2) * 1000, s);
      at(3000, 400, p => op(E.tl, p), lin);
      at(3150, 650, p => { op(E.ins, p); dy(E.ins, 12 * (1 - p)); });
      play(items, 3850, 5);
    }
  };

  Deck.registerSim('fenetre', {
    steps: 5,
    mount(el, c) { ctx = c || {}; build(el); cur = 0; apply(0); },
    go(k, o = {}) {
      const animate = !o.instant && !ctx.reduced && k === cur + 1 && ANIM[k];
      stop();
      cur = k;
      apply(animate ? k - 1 : k);
      if (animate) ANIM[k]();
    },
    final() { stop(); cur = 5; apply(5); },
    enter() {},
    leave() { stop(); }
  });
})();
