/*
  Simulation « pannes » (diapositive 11) : réplication quand une machine tombe.
  À gauche HDFS (3 DataNodes, 2 copies par bloc), à droite Cassandra (2 nœuds, RF = 2).
  L'état de chaque étape est un ensemble de classes sur la racine ; les transitions CSS
  font les changements d'état, les jetons (requêtes, réponses, rattrapage) voyagent en rAF.
*/
(() => {
  'use strict';
  const NS = 'http://www.w3.org/2000/svg';

  // Typographie française : espace insécable avant « : », fine insécable avant « ; ? ! », nombre + unité.
  const fr = t => t.replace(/ :/g, '\u00a0:').replace(/ ([;?!])/g, '\u202f$1').replace(/(\d) (s|kW|min)\b/g, '$1\u00a0$2');
  const FACT = 'Cluster complet : 70 s de panne, 10 004 / 10 004 fenêtres identiques.';
  // Légende : [phrase dite, ligne factuelle facultative]
  const CAPTIONS = [
    ['Chaque donnée existe en deux copies, sur deux machines différentes.'],
    ['HDFS : si le DataNode 2 tombe, chaque bloc garde une copie vivante, le fichier reste lisible.'],
    ['Cassandra : le nœud 2 tombe, les écritures en ONE continuent sur le nœud 1.'],
    ['Lecture en ONE : 1 réponse exigée, le nœud 1 répond, la lecture réussit.'],
    ['Lecture en QUORUM : 2 réponses exigées, un seul nœud vivant, la lecture est refusée.'],
    ['Le nœud 2 revient, le nœud 1 lui renvoie les écritures manquées, et QUORUM répond de nouveau.', FACT]
  ].map(c => c.map(fr));
  const CAPTION_FINAL = ['Avec deux copies, un DataNode ou un nœud Cassandra peut tomber sans perte.', FACT].map(fr);

  // Classes ajoutées à chaque étape (cumulatives) ; à l'étape 5 le nœud 2 n'est plus en panne.
  const STEP = [[],
    ['h-down', 'h-r1', 'h-r2', 'h-r3', 'h-ok'],
    ['c-down', 'c-w'],
    ['one-ask', 'one'],
    ['q-ask', 'q-cnt', 'q-no'],
    ['c-sync', 'q-ok']];
  const ALL = [...new Set(STEP.flat()), 'h-flash', 'c-flash', 'n1-hit', 'n2-miss'];
  const stateOf = k => {
    const s = new Set(STEP.slice(1, k + 1).flat());
    if (k >= 5) s.delete('c-down');
    return s;
  };

  // ---------- Géométrie ----------
  const DN = [10, 183, 356];                 // x des DataNodes (largeur 154, y 140..274)
  const SLOT = [160, 270, 380];              // centres des emplacements du lecteur
  const N1 = { x: 840, y: 52 }, N2 = { x: 840, y: 190 }, NW = 220, NH = 92;

  const block = (x, y, n, cls) =>
    `<g class="pn-blk ${cls}"><rect x="${x}" y="${y}" width="60" height="50" rx="2"/>` +
    `<text x="${x + 30}" y="${y + 31}" text-anchor="middle">bloc ${n}</text></g>`;

  const dataNode = (i, blocks) => {
    const x = DN[i], c = x + 77;
    return `<g class="pn-dn pn-dn${i + 1}">
      <rect class="pn-box" x="${x}" y="140" width="154" height="114" rx="3"/>
      <line class="pn-sep" x1="${x}" y1="178" x2="${x + 154}" y2="178"/>
      <text class="pn-name" x="${x + 14}" y="166">DataNode ${i + 1}</text>
      <circle class="pn-led" cx="${x + 140}" cy="160" r="4"/>
      ${block(x + 12, 190, blocks[0], 'b' + blocks[0])}${block(x + 82, 190, blocks[1], 'b' + blocks[1])}
      ${i === 1 ? `<text class="pn-down-txt" x="${c}" y="282" text-anchor="middle">en panne</text>` : ''}
    </g>`;
  };

  const cells = (nx, ny, cls) => {
    let s = '';
    for (let k = 0; k < 6; k++) {
      const x = nx + 14 + k * 28, y = ny + 60;
      s += `<rect class="pn-cell ${k < 4 ? 'base' : 'new w' + (k + 1)} ${cls}" x="${x}" y="${y}" width="22" height="22" rx="2"/>`;
    }
    return s;
  };

  const casNode = (n, p) => `<g class="pn-node pn-n${n}">
      <rect class="pn-box" x="${p.x}" y="${p.y}" width="${NW}" height="${NH}" rx="3"/>
      <text class="pn-name" x="${p.x + 14}" y="${p.y + 26}">Nœud ${n}</text>
      <circle class="pn-led" cx="${p.x + NW - 16}" cy="${p.y + 20}" r="4"/>
      ${n === 2 ? `<text class="pn-down-txt" x="${p.x + NW - 30}" y="${p.y + 26}" text-anchor="end">en panne</text>` : ''}
      <text class="pn-part" x="${p.x + 14}" y="${p.y + 50}">compteur 1, 16 déc.</text>
      ${cells(p.x, p.y, 'c' + n)}
    </g>`;

  const fetchPath = (id, x, sx) => `<path id="${id}" class="pn-route" d="M${x} 240 L${x} 274 C${x} 304 ${sx} 300 ${sx} 328"/>`;

  const SVG = `
<svg viewBox="0 0 1120 500" xmlns="${NS}" aria-hidden="true">
  <line class="pn-div" x1="548" y1="4" x2="548" y2="420"/>

  <!-- HDFS -->
  <text class="pn-title" x="0" y="24">HDFS<tspan class="pn-sub" dx="14">3 DataNodes, 2 copies par bloc</tspan></text>
  <text class="pn-aside" x="178" y="76" text-anchor="end">carte des blocs</text>
  <g class="pn-nn">
    <rect class="pn-box" x="190" y="48" width="140" height="44" rx="3"/>
    <text class="pn-name" x="260" y="76" text-anchor="middle">NameNode</text>
  </g>
  <line class="pn-hb hb1" x1="225" y1="92" x2="87" y2="140"/>
  <line class="pn-hb hb2" x1="260" y1="92" x2="260" y2="140"/>
  <line class="pn-hb hb3" x1="295" y1="92" x2="433" y2="140"/>
  <text class="pn-hb-txt" x="342" y="67">DataNode 2<tspan x="342" dy="20">ne répond plus</tspan></text>
  ${fetchPath('pn-f1', 52, SLOT[0])}${fetchPath('pn-f2', 398, SLOT[1])}${fetchPath('pn-f3', 468, SLOT[2])}
  ${dataNode(0, [1, 3])}${dataNode(1, [1, 2])}${dataNode(2, [2, 3])}
  <text class="pn-name" x="10" y="354">Lecteur</text>
  ${SLOT.map((c, k) => `<g class="pn-slot s${k + 1}"><rect x="${c - 46}" y="328" width="92" height="40" rx="2"/>` +
    `<text x="${c}" y="354" text-anchor="middle">bloc ${k + 1}</text></g>`).join('')}
  <g class="pn-hok">
    <path class="pn-check" d="M116 399 l5 5 l10 -11"/>
    <text x="140" y="406">fichier lisible : 3 blocs sur 3</text>
  </g>

  <!-- Cassandra -->
  <text class="pn-title" x="580" y="24">Cassandra<tspan class="pn-sub" dx="14">2 nœuds, facteur de réplication 2</tspan></text>
  <path id="pn-q1" class="pn-link l1" d="M680 167 C760 167 760 98 840 98"/>
  <path id="pn-q2" class="pn-link l2" d="M680 167 C760 167 760 236 840 236"/>
  <path id="pn-arc" class="pn-link arc" d="M1060 98 C1114 98 1114 236 1060 236"/>
  <g class="pn-client">
    <rect class="pn-box" x="580" y="142" width="100" height="50" rx="3"/>
    <text class="pn-name" x="630" y="173" text-anchor="middle">Client</text>
  </g>
  ${casNode(1, N1)}${casNode(2, N2)}
  <text class="pn-cnt" x="950" y="172" text-anchor="middle">1 copie vivante, 2 exigées</text>

  <line class="pn-rule" x1="580" y1="306" x2="1120" y2="306"/>
  <g class="pn-row r1">
    <text class="pn-cl" x="580" y="334">ONE</text>
    <text class="pn-req" x="700" y="334">1 réponse exigée</text>
    <text class="pn-res ok" x="920" y="334">1 reçue : réussie</text>
  </g>
  <g class="pn-row r2">
    <text class="pn-cl" x="580" y="364">QUORUM</text>
    <text class="pn-req" x="700" y="364">⌊2/2⌋ + 1 = 2 exigées</text>
    <text class="pn-res ko" x="920" y="364">1 nœud vivant : refusée</text>
  </g>
  <g class="pn-row r3">
    <text class="pn-cl" x="580" y="396">QUORUM</text>
    <text class="pn-req" x="700" y="396">nœud 2 revenu</text>
    <text class="pn-res ok" x="920" y="396">2 reçues : réussie</text>
  </g>

  <line class="pn-rule" x1="0" y1="440" x2="1120" y2="440"/>
  <text class="pn-cap" x="0" y="470"></text>
  <text class="pn-cap2" x="0" y="495"></text>
  <g class="pn-fx"></g>
</svg>`;

  // ---------- Moteur ----------
  let root, fx, cap, cap2, ctx, cur = 0, gen = 0, timers = [];

  const ease = t => (t < .5 ? 4 * t * t * t : 1 - Math.pow(-2 * t + 2, 3) / 2);
  const at = (ms, fn) => { const g = gen; timers.push(setTimeout(() => { if (g === gen) fn(); }, ms)); };
  const flag = (c, on) => root.classList.toggle(c, on);

  function stop() {
    gen++;
    timers.forEach(clearTimeout); timers = [];
    fx.replaceChildren();
    ['h-flash', 'c-flash', 'n1-hit', 'n2-miss'].forEach(c => flag(c, false));
  }

  function apply(k, instant) {
    if (instant) root.classList.add('instant');
    const s = stateOf(k);
    ALL.forEach(c => flag(c, s.has(c)));
    if (instant) { void root.offsetWidth; root.classList.remove('instant'); }
  }

  function caption(c, animate) {
    if (cap.textContent === c[0] && cap2.textContent === (c[1] || '')) return;
    cap.textContent = c[0];
    cap2.textContent = c[1] || '';
    if (animate) [cap, cap2].forEach((t, i) => t.animate(
      [{ opacity: 0, transform: 'translateY(6px)' }, { opacity: 1, transform: 'none' }],
      { duration: 420, delay: i * 120, easing: 'cubic-bezier(.2,.8,.2,1)', fill: 'backwards' }));
  }

  // Un jeton parcourt un chemin (rev : de la fin vers le début) en traçant sa trace.
  function fly(id, t0, dur, tone, opt = {}) {
    at(t0, () => {
      const g = gen, p = root.querySelector('#' + id), L = p.getTotalLength();
      const trail = document.createElementNS(NS, 'path');
      trail.setAttribute('d', p.getAttribute('d'));
      trail.setAttribute('class', 'pn-trail ' + tone);
      trail.style.strokeDasharray = L + ' ' + L;
      const tok = document.createElementNS(NS, opt.square ? 'rect' : 'circle');
      tok.setAttribute('class', 'pn-tok ' + tone);
      if (opt.square) { tok.setAttribute('width', 14); tok.setAttribute('height', 14); tok.setAttribute('rx', 2); }
      else tok.setAttribute('r', 6);
      fx.append(trail, tok);
      const t1 = performance.now();
      const frame = now => {
        if (g !== gen) return;
        const q = Math.min(1, (now - t1) / dur), e = ease(q);
        const d = opt.rev ? L * (1 - e) : L * e, pt = p.getPointAtLength(d);
        if (opt.square) { tok.setAttribute('x', pt.x - 7); tok.setAttribute('y', pt.y - 7); }
        else { tok.setAttribute('cx', pt.x); tok.setAttribute('cy', pt.y); }
        trail.style.strokeDashoffset = opt.rev ? -(L * (1 - e)) : L * (1 - e);
        if (q < 1) return requestAnimationFrame(frame);
        const out = { duration: opt.keep ? 600 : 380, delay: opt.keep ? 250 : 60, fill: 'forwards', easing: 'ease-out' };
        trail.animate([{ opacity: 1 }, { opacity: 0 }], out);
        tok.animate([{ opacity: 1 }, { opacity: 0 }], out).onfinish = () => { trail.remove(); tok.remove(); };
      };
      requestAnimationFrame(frame);
    });
  }

  const pulse = (c, t0, len) => { at(t0, () => flag(c, true)); at(t0 + len, () => flag(c, false)); };

  // Chorégraphies : partent de l'état k-1, finissent sur l'état k (durée en ms).
  const PLAY = {
    1: () => {
      pulse('h-flash', 0, 280); at(240, () => flag('h-down', true));
      fly('pn-f1', 700, 620, 'sig', { keep: true }); at(1300, () => flag('h-r1', true));
      fly('pn-f2', 920, 620, 'sig', { keep: true }); at(1520, () => flag('h-r2', true));
      fly('pn-f3', 1140, 620, 'sig', { keep: true }); at(1740, () => flag('h-r3', true));
      at(1900, () => flag('h-ok', true));
      return 2400;
    },
    2: () => {
      pulse('c-flash', 0, 280); at(240, () => flag('c-down', true));
      fly('pn-q1', 600, 480, 'sig', { square: true });
      fly('pn-q1', 880, 480, 'sig', { square: true });
      at(1080, () => flag('c-w', true));    // la 2e cellule suit avec un retard CSS
      return 1900;
    },
    3: () => {
      flag('one-ask', true);
      fly('pn-q1', 0, 560, 'sig');
      pulse('n1-hit', 540, 360);
      fly('pn-q1', 700, 560, 'ok', { rev: true });
      at(1240, () => flag('one', true));
      return 1700;
    },
    4: () => {
      flag('q-ask', true);
      fly('pn-q1', 0, 560, 'sig');
      pulse('n1-hit', 540, 360);
      pulse('n2-miss', 640, 620); at(700, () => flag('q-cnt', true));
      fly('pn-q1', 1180, 560, 'ko', { rev: true });
      at(1720, () => flag('q-no', true));
      return 2200;
    },
    5: () => {
      flag('c-down', false);
      fly('pn-arc', 380, 560, 'sig', { square: true });
      fly('pn-arc', 560, 560, 'sig', { square: true });
      at(1000, () => flag('c-sync', true));
      fly('pn-q1', 1150, 380, 'sig');
      pulse('n1-hit', 1520, 300);
      fly('pn-arc', 1530, 320, 'sig');
      fly('pn-arc', 1880, 320, 'ok', { rev: true });
      fly('pn-q1', 2220, 380, 'ok', { rev: true });
      at(2600, () => flag('q-ok', true));
      return 3000;
    }
  };

  Deck.registerSim('pannes', {
    steps: 5,
    mount(el, c) {
      ctx = c;
      root = el;
      root.classList.add('sim-pannes');
      root.innerHTML = fr(SVG);
      fx = root.querySelector('.pn-fx');
      cap = root.querySelector('.pn-cap');
      cap2 = root.querySelector('.pn-cap2');
      apply(0, true);
      caption(CAPTIONS[0], false);
    },
    go(k, o = {}) {
      stop();
      const forward = !o.instant && !ctx.reduced && k === cur + 1 && PLAY[k];
      cur = k;
      if (!forward) { apply(k, true); caption(CAPTIONS[k], false); return; }
      apply(k - 1, true);
      caption(CAPTIONS[k], true);
      const end = PLAY[k]();
      at(end, () => apply(k, false));     // filet de sécurité : l'état final exact
    },
    final() {
      stop();
      cur = 5;
      apply(5, true);
      caption(CAPTION_FINAL, false);
    },
    enter() {},
    leave() { stop(); apply(cur, true); }
  });
})();
