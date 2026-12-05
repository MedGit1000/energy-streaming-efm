/*
  Simulation « retards » (diapositive 8) : doublons et retards par heure de la mesure.
  Bandes horizontales : ordre d'arrivée (haut), axe de l'heure de la mesure 19:30 → 20:00 avec la
  fenêtre suivie [19:39, 19:44[ et le watermark (milieu), compteurs et bac « comptées » (bas).
  setState(k) dessine l'état complet de l'étape k ; play(k) anime k-1 → k puis finit par setState(k).
*/
(() => {
  'use strict';
  const X = m => 40 + (m - 30) * 1040 / 30;          // minute après 19 h → abscisse
  const LY = 40, DY = 226, AY = 300, TOP = 146, R = 16;
  const W0 = X(39), W1 = X(44), WM = (W0 + W1) / 2, LOCK = W1 - 22, RY = 272;
  const TEN = X(40) - X(30);                           // 10 minutes en px
  const SX = [200, 380, 560, 740, 920];                // emplacements dans l'ordre d'arrivée
  const RD = [
    { k: 'A', t: 39, id: '3fa2' },
    { k: 'B', t: 41, id: '8c41' },
    { k: 'B', t: 41, id: '8c41', dup: true },
    { k: 'C', t: 58, id: 'd907' },
    { k: 'D', t: 42, id: '51be', late: true },
  ];
  const HOVER = [X(41), 164];
  const IMPACT = [LOCK, TOP - 22 - R];                 // D rebondit sur le cadenas
  const TRAY = [586, 346];                              // couloir « écartée, comptée » sous l'axe
  const LATEST = [null, 39, 41, 41, 58, 58];            // heure la plus récente vue après l'étape k
  const CAPS = [
    'Chaque mesure a son heure. Nous suivons la fenêtre de 19:39 à 19:44.',
    'A (19:39) est retenue. Watermark = 19:39 − 10 min = 19:29.',
    'B (19:41) est retenue. Le watermark avance : 19:41 − 10 min = 19:31.',
    'B revient avec le même identifiant : c’est un doublon, il est retiré.',
    'C (19:58) : watermark = 19:48, après la fin de la fenêtre (19:44). Elle se ferme.',
    'D (19:42) arrive après C, mais 19:42 < 19:48 : trop tard. Écartée, mais comptée.',
  ];
  // Libellés des compteurs, accordés au nombre (pluriel à partir de 2)
  const LABELS = [
    n => n > 1 ? 'retenues dans la fenêtre' : 'retenue dans la fenêtre',
    n => n > 1 ? 'doublons retirés' : 'doublon retiré',
    n => n > 1 ? 'retards écartés, comptés' : 'retard écarté, compté',
  ];
  const hm = m => '19:' + String(m).padStart(2, '0');
  const f = n => Math.round(n * 10) / 10;

  // Courbes de Bézier cubiques : point, et début de courbe jusqu'à t (de Casteljau)
  const lerp = (a, b, t) => [a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t];
  const P = p => f(p[0]) + ' ' + f(p[1]);
  function cut(p, t) {
    const a = lerp(p[0], p[1], t), b = lerp(p[1], p[2], t), c = lerp(p[2], p[3], t);
    const d = lerp(a, b, t), e = lerp(b, c, t), g = lerp(d, e, t);
    return { end: g, d: 'C' + P(a) + ' ' + P(d) + ' ' + P(g) };
  }
  const drop = (a, b) => { const h = (b[1] - a[1]) * .55; return [a, [a[0], a[1] + h], [b[0], b[1] - h], b]; };
  const PATH = RD.map((r, i) => {
    const a = [SX[i], LY];
    if (r.dup) return [drop(a, HOVER)];
    if (r.late) return [[a, [905, 80], [600, 60], IMPACT], [IMPACT, [530, 52], [590, 170], TRAY]];
    return [drop(a, [X(r.t), DY])];
  });
  const segD = s => 'M' + P(s[0]) + cut(s, 1).d;

  // Interpolations (rAF) annulables : toute nouvelle consigne incrémente gen
  let gen = 0;
  const E = {
    out: t => 1 - Math.pow(1 - t, 3),
    inOut: t => t < .5 ? 4 * t * t * t : 1 - Math.pow(-2 * t + 2, 3) / 2,
    in: t => t * t * (1.6 * t - .6),
  };
  function tw(ms, fn, ease = E.out) {
    const g = gen;
    return new Promise(res => {
      let t0 = null;
      const step = now => {
        if (g !== gen) return res(false);
        if (t0 === null) t0 = now;
        const p = Math.min(1, (now - t0) / ms);
        fn(ease(p), p);
        if (p < 1) requestAnimationFrame(step); else res(true);
      };
      requestAnimationFrame(step);
    });
  }
  const wait = ms => tw(ms, () => {});

  let root, $, cur = 0;
  const tags = [], movers = [], trails = [], stems = [], times = [];

  function build(el) {
    el.classList.add('sim-retards');
    const ticks = [];
    for (let m = 30; m <= 60; m++) {
      const major = m % 5 === 0;
      if (!major) continue;                            // ponytail: graduations de 5 min seulement
      ticks.push(`<line x1="${f(X(m))}" x2="${f(X(m))}" y1="${AY}" y2="${AY + (major ? 9 : 5)}" class="${major ? 'tk-M' : 'tk-m'}"/>`);
      if (major && m !== 40 && m !== 45) ticks.push(`<text x="${f(X(m))}" y="${AY + 28}" class="tk-l">${m === 60 ? '20:00' : hm(m)}</text>`);
    }
    const tagHTML = RD.map((r, i) => `
      <g class="tag" data-i="${i}">
        <line class="strike" x1="-26" x2="104" y1="0" y2="0"/>
        <circle r="${R + 1}"/><text class="lt" dy=".35em">${r.k}</text>
        <text class="time" x="28" y="-4">${hm(r.t)}</text>
      </g>`).join('');
    const moverHTML = RD.map((r, i) => `
      <line class="stem" data-i="${i}" x1="${f(X(r.t))}" x2="${f(X(r.t))}" y1="${DY + R}" y2="${AY}"/>
      <text class="ptime" data-i="${i}" x="${f(X(r.t))}" y="${DY - R - 10}">${hm(r.t)}</text>
      <g class="mv${r.dup ? ' dup' : ''}${r.late ? ' late' : ''}" data-i="${i}"><circle r="${R}"/><text dy=".35em">${r.k}</text></g>`).join('');
    const tally = LABELS.map((lab, j) => `<g class="col c${j}" transform="translate(${[0, 380, 720][j]} 0)">
        <circle class="dot" cx="5" cy="430" r="5"/>
        <text class="num" x="20" y="441">0</text><text class="nl" x="50" y="440">${lab(0)}</text></g>`).join('');

    el.innerHTML = `<svg viewBox="0 0 1120 500" width="1120" height="500" role="img"
      aria-label="Doublons et retards : fenêtre de 19:39 à 19:44, watermark, mesures retenues, doublon retiré, retard écarté et compté">
      <defs><pattern id="ret-hatch" width="7" height="7" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
        <line x1="0" y1="0" x2="0" y2="7" class="hatch"/></pattern></defs>

      <text class="lab" x="0" y="46">Ordre d’arrivée</text>
      <text class="lab" x="0" y="352">Heure de la mesure</text>

      <rect class="win" x="${f(W0)}" y="${TOP}" width="${f(W1 - W0)}" height="${AY - TOP}"/>
      <rect class="curtain" x="0" y="${TOP}" width="0" height="${AY - TOP}"/>
      <text class="late-zone" x="12" y="${TOP + 26}">trop tard</text>
      <line class="wedge" x1="${f(W0)}" x2="${f(W0)}" y1="${TOP}" y2="${AY}"/>
      <line class="wedge open" x1="${f(W1)}" x2="${f(W1)}" y1="${TOP}" y2="${AY}"/>
      <line class="lid" x1="${f(W0)}" x2="${f(W0)}" y1="${TOP}" y2="${TOP}"/>
      <g class="lock" transform="translate(${f(LOCK)} ${TOP - 1})">
        <path d="M-5.5 -14v-5a5.5 5.5 0 0 1 11 0v5"/><rect x="-9" y="-15" width="18" height="14" rx="2"/></g>

      <g class="trails">${RD.map((r, i) => `<path class="trail" data-i="${i}"/>`).join('')}
        <path class="reject"/></g>

      <line class="axis" x1="0" x2="1110" y1="${AY}" y2="${AY}"/>
      ${ticks.join('')}
      <text class="wl" x="${f(W0)}" y="${AY + 28}">19:39</text>
      <text class="wl w1" x="${f(W1)}" y="${AY + 28}">19:44</text>
      <text class="wstate" x="${f(WM)}" y="352">fenêtre ouverte</text>

      <g class="wm">
        <line class="wm-line" x1="0" x2="0" y1="80" y2="${AY + 8}"/>
        <text class="wm-l" x="9" y="90">watermark <tspan class="wm-v">19:29</tspan></text>
        <text class="wm-c" x="9" y="113">19:39 − 10 min</text>
        <line class="ruler" x1="0" x2="${f(TEN)}" y1="${RY}" y2="${RY}"/>
        <line class="ruler" x1="${f(TEN)}" x2="${f(TEN)}" y1="${RY - 7}" y2="${RY + 7}"/>
        <text class="ruler-l" x="${f(TEN / 2)}" y="${RY - 8}">10 min</text>
      </g>

      <g class="xmark" transform="translate(${f(HOVER[0])} ${HOVER[1]})"><path d="M-6 -6L6 6M6 -6L-6 6"/></g>
      ${tagHTML}

      <g class="match">
        <path class="match-arc" d="M${SX[1] + 60} 64Q${(SX[1] + SX[2]) / 2 + 60} 92 ${SX[2] + 60} 64"/>
        <text class="match-l" x="${(SX[1] + SX[2]) / 2 + 60}" y="104">même identifiant</text>
        <circle class="match-ring" cx="${f(X(41))}" cy="${DY}" r="${R + 6}"/>
        <line class="match-link" x1="${f(X(41))}" x2="${f(X(41))}" y1="${HOVER[1] + R + 3}" y2="${DY - R - 7}"/>
      </g>

      <line class="lane" x1="${TRAY[0] - 22}" x2="${TRAY[0] + 170}" y1="${TRAY[1] + R + 3}" y2="${TRAY[1] + R + 3}"/>
      <text class="lane-l" x="${TRAY[0] + 26}" y="352">écartée, comptée</text>
      <line class="rule" x1="0" x2="1120" y1="384" y2="384"/>
      ${tally}

      ${moverHTML}
      <text class="cap" x="0" y="489"></text>
    </svg>`;
    root = el;
    $ = s => el.querySelector(s);
    el.querySelectorAll('.tag').forEach(n => tags.push(n));
    el.querySelectorAll('.mv').forEach(n => movers.push(n));
    el.querySelectorAll('.trail').forEach(n => trails.push(n));
    el.querySelectorAll('.stem').forEach(n => stems.push(n));
    el.querySelectorAll('.ptime').forEach(n => times.push(n));
  }

  // ---------- Petits setters ----------
  const show = (n, o) => { n.style.opacity = o; };
  const at = (n, x, y, s = 1, sy = s) => n.setAttribute('transform', `translate(${f(x)} ${f(y)}) scale(${s} ${sy})`);
  function setTag(i, x, mode) {             // mode : hidden | live (en lice) | left (partie) | done
    const n = tags[i], r = RD[i];
    at(n, x, LY);
    show(n, mode === 'hidden' ? 0 : 1);
    n.classList.toggle('live', mode === 'live');
    n.classList.toggle('dup', mode === 'done' && !!r.dup);
    n.classList.toggle('late', mode === 'done' && !!r.late);
    show(n.querySelector('.strike'), mode === 'done' && r.dup ? 1 : 0);
  }
  function setStem(i, p) {                   // p : 0 → 1, la tige pousse jusqu'à l'axe
    stems[i].setAttribute('y2', f(DY + R + (AY - DY - R) * p));
    show(stems[i], p > 0 ? 1 : 0);
  }
  function setWM(m) {
    const g = $('.wm');
    if (m == null) { show(g, 0); $('.curtain').setAttribute('width', 0); show($('.late-zone'), 0); return; }
    const x = X(m - 10);
    show(g, 1);
    g.setAttribute('transform', `translate(${f(x)} 0)`);
    $('.wm-v').textContent = hm(Math.round(m - 10));
    $('.wm-c').textContent = hm(Math.round(m)) + ' − 10 min';
    $('.curtain').setAttribute('width', f(Math.max(0, x)));
    show($('.late-zone'), x > 150 ? 1 : 0);
  }
  function setLid(p) {                       // p : 0 ouverte → 1 fermée
    $('.lid').setAttribute('x2', f(W0 + (W1 - W0) * p));
    show($('.lid'), p > 0 ? 1 : 0);
  }
  function setClosed(c) {
    root.classList.toggle('closed', c);
    $('.wstate').textContent = c ? 'fenêtre fermée' : 'fenêtre ouverte';
  }
  function setCount(j, n, anim) {
    const t = root.querySelectorAll('.num')[j];
    t.textContent = n;
    root.querySelectorAll('.nl')[j].textContent = LABELS[j](n);
    if (anim) return tw(420, e => { t.setAttribute('transform', `translate(0 ${f(12 * (1 - e))})`); show(t, e); });
    t.removeAttribute('transform'); show(t, 1);
  }
  function setCap(k, anim) {
    const c = $('.cap');
    c.textContent = CAPS[k];
    if (anim) return tw(380, e => { show(c, e); c.setAttribute('transform', `translate(${f(-10 * (1 - e))} 0)`); });
    show(c, 1); c.removeAttribute('transform');
  }

  // ---------- État complet de l'étape k ----------
  function setState(k) {
    gen++;
    root.classList.remove('anim');
    RD.forEach((r, i) => {
      const arrived = i < k;
      setTag(i, SX[i], arrived ? 'done' : 'hidden');
      trails[i].setAttribute('d', arrived ? segD(PATH[i][0]) : '');
      const mv = movers[i];
      mv.classList.remove('hit');
      mv.classList.toggle('late-on', arrived && !!r.late);
      tags[i].classList.remove('seen');
      if (!arrived || r.dup) show(mv, 0);
      else { show(mv, 1); r.late ? at(mv, TRAY[0], TRAY[1]) : at(mv, X(r.t), DY); }
      const kept = arrived && !r.dup && !r.late;
      setStem(i, kept ? 1 : 0);
      show(times[i], kept ? 1 : 0);
    });
    $('.reject').setAttribute('d', k >= 5 ? segD(PATH[4][1]) : '');
    root.classList.toggle('has-late', k >= 5);
    show($('.xmark'), k >= 3 ? 1 : 0);
    show($('.match'), 0);
    setWM(LATEST[k]);
    setLid(k >= 4 ? 1 : 0);
    setClosed(k >= 4);
    show($('.lock'), k >= 4 ? 1 : 0);
    $('.lock').setAttribute('transform', `translate(${f(LOCK)} ${TOP - 1})`);
    $('.w1').classList.remove('flash');
    setCount(0, Math.min(k, 2)); setCount(1, k >= 3 ? 1 : 0); setCount(2, k >= 5 ? 1 : 0);
    setCap(k);
  }

  // ---------- Chorégraphies (étape k-1 → k) ----------
  async function arrive(i) {
    setTag(i, SX[i] - 28, 'live');
    show(tags[i], 0);
    return tw(270, e => { at(tags[i], SX[i] - 28 * (1 - e), LY); show(tags[i], e); });
  }
  async function fly(i, seg, ms, ease) {
    const p = PATH[i][seg], mv = movers[i], prefix = 'M' + P(p[0]);
    const path = seg ? $('.reject') : trails[i];
    show(mv, 1);
    return tw(ms, e => {
      const c = cut(p, e);
      at(mv, c.end[0], c.end[1]);
      path.setAttribute('d', prefix + c.d);
    }, ease);
  }
  async function depart(i, ms) {
    const ok = arrive(i);
    if (!await ok) return false;
    setTag(i, SX[i], 'left');
    return fly(i, 0, ms, E.inOut);
  }
  async function land(i) {
    const mv = movers[i];
    tw(260, e => at(mv, X(RD[i].t), DY, 1 + .12 * Math.sin(e * Math.PI), 1 - .1 * Math.sin(e * Math.PI)));
    tw(280, e => { show(times[i], e); times[i].setAttribute('transform', `translate(0 ${f(6 * (1 - e))})`); });
    return tw(320, e => setStem(i, e), E.inOut);
  }
  async function slideWM(from, to, ms, onX) {
    show($('.wm'), 1);
    return tw(ms, e => { const m = from + (to - from) * e; setWM(m); if (onX) onX(X(m - 10)); }, E.inOut);
  }
  async function closeWindow() {
    $('.w1').classList.add('flash');
    await tw(260, e => setLid(e), E.inOut);
    setClosed(true);
    const lk = $('.lock');
    return tw(220, e => { show(lk, e); lk.setAttribute('transform', `translate(${f(LOCK)} ${f(TOP - 1 - 10 * (1 - e))})`); });
  }

  const PLAY = {
    async 1(alive) {
      if (!await depart(0, 640) || !alive()) return;
      await land(0); if (!alive()) return;
      setCount(0, 1, true);
      setWM(39); show($('.wm'), 0);
      await tw(420, e => show($('.wm'), e));
    },
    async 2(alive) {
      if (!await depart(1, 620) || !alive()) return;
      await land(1); if (!alive()) return;
      setCount(0, 2, true);
      await slideWM(39, 41, 520);
    },
    async 3(alive) {
      if (!await depart(2, 560) || !alive()) return;
      const mv = movers[2], m = $('.match');
      // l'identifiant est reconnu : même id que le premier B
      tags[1].classList.add('seen'); tags[2].classList.add('seen');
      mv.classList.add('hit');
      await tw(260, e => show(m, e)); if (!alive()) return;
      await wait(280); if (!alive()) return;
      // rejeté : petit rebond vers le haut puis disparition
      show($('.xmark'), 0);
      tw(260, e => show($('.xmark'), e));
      setTag(2, SX[2], 'done'); tags[2].classList.add('seen');
      setCount(1, 1, true);
      tw(420, e => show(m, 1 - e), E.in);
      await tw(420, e => { at(mv, HOVER[0], HOVER[1] - 38 * Math.sin(e * Math.PI * .6), 1 - .45 * e); show(mv, 1 - e); });
    },
    async 4(alive) {
      if (!await depart(3, 540) || !alive()) return;
      land(3);
      await wait(160); if (!alive()) return;
      let closing = null;
      await slideWM(41, 58, 720, x => { if (!closing && x >= W1) closing = closeWindow(); });
      if (closing) await closing;
    },
    async 5(alive) {
      if (!await depart(4, 560) || !alive()) return;
      const mv = movers[4];
      mv.classList.add('late-on');
      root.classList.add('impact');
      await tw(160, e => at(mv, IMPACT[0], IMPACT[1] + 3 * Math.sin(e * Math.PI), 1 + .14 * Math.sin(e * Math.PI), 1 - .18 * Math.sin(e * Math.PI))); if (!alive()) return;
      root.classList.remove('impact');
      setTag(4, SX[4], 'done');
      await fly(4, 1, 680, E.inOut); if (!alive()) return;
      root.classList.add('has-late');
      setCount(2, 1, true);
      await tw(200, e => at(mv, TRAY[0], TRAY[1] - 5 * Math.sin(e * Math.PI)));
    },
  };

  async function play(k) {
    setState(k - 1);
    const g = gen, alive = () => g === gen;
    root.classList.add('anim');
    setCap(k, true);
    await PLAY[k](alive);
    if (alive()) setState(k);
  }

  Deck.registerSim('retards', {
    steps: 5,
    mount(el) { build(el); setState(0); },
    go(step, { instant } = {}) {
      const prev = cur;
      cur = step;
      if (!instant && step === prev + 1) play(step); else setState(step);
    },
    final() { cur = 5; setState(5); },
    enter() {},
    leave() { setState(cur); },
  });
})();
