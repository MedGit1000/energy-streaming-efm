/*
  Moteur de la présentation (aucune dépendance, fonctionne hors ligne en file://).

  Chaque simulation s'enregistre avec Deck.registerSim(nom, définition) et se monte dans
  <div class="sim" data-sim="nom"></div>. Définition :
    steps      nombre d'étapes jouées une à une par → (0 = état initial)
    mount(el, ctx)       construit le DOM dans el ; ctx = { pdf, reduced, slide }
    go(step, {instant})  affiche l'étape step en animant depuis l'état courant ;
                         doit aussi marcher en arrière et en saut direct (idempotent)
    final()              état final explicite, sans animation (PDF, aperçus du script)
    enter() / leave()    facultatifs : démarrer / arrêter les animations d'ambiance

  Clavier : → espace PageDown = étape ou diapositive suivante ; ← PageUp = précédente ;
  N = script ; F = plein écran ; P = vue d'ensemble ; R = rejouer la simulation.
  URL : #7 = diapositive 7 ; #7.3 = diapositive 7 à l'étape 3 ; ?pdf = PDF ; ?pdf&script = script A4.
*/
(() => {
  'use strict';
  const params = new URLSearchParams(location.search);
  const PDF = params.has('pdf');
  const SCRIPT = params.has('script');
  const reduced = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const defs = {};
  window.Deck = { registerSim: (name, def) => { defs[name] = def; }, pdf: PDF, reduced };

  document.addEventListener('DOMContentLoaded', () => {
    const deck = document.getElementById('deck');
    const slides = [...deck.querySelectorAll('.slide')];
    slides.forEach((s, k) => s.querySelectorAll('[data-num]').forEach(n => { n.textContent = k + 1; }));

    // Montage des simulations
    slides.forEach(slide => {
      const el = slide.querySelector('.sim[data-sim]');
      if (!el) return;
      const def = defs[el.dataset.sim];
      if (!def) { el.textContent = 'Simulation « ' + el.dataset.sim + ' » introuvable'; return; }
      try {
        def.mount(el, { pdf: PDF, reduced, slide });
        slide._sim = { def, step: 0 };
        if (PDF) def.final();
      } catch (err) {
        console.error(err);
        el.textContent = 'Erreur dans la simulation « ' + el.dataset.sim + ' » : ' + err.message;
      }
    });

    if (SCRIPT) return scriptPages(deck, slides);
    if (PDF) return;

    const panel = document.getElementById('notes-panel');
    const progress = document.getElementById('progress');
    let i = 0;

    function fit() {
      const s = Math.min(innerWidth / 1280, innerHeight / 720);
      slides.forEach(sl => { sl.style.transform = `translate(-50%,-50%) scale(${s})`; });
    }
    function setHash() {
      const sim = slides[i]._sim;
      const h = '#' + (i + 1) + (sim && sim.step ? '.' + sim.step : '');
      history.replaceState(null, '', location.pathname + location.search + h);
      if (progress) progress.style.width = ((i + 1) / slides.length * 100) + '%';
    }
    function goStep(step, instant) {
      const sim = slides[i]._sim;
      if (!sim) return;
      sim.step = Math.max(0, Math.min(sim.def.steps, step));
      try { sim.def.go(sim.step, { instant }); } catch (err) { console.error(err); }
      setHash();
    }
    function show(n, step = 0) {
      const old = slides[i];
      if (old && old._sim && old._sim.def.leave) old._sim.def.leave();
      i = Math.max(0, Math.min(slides.length - 1, n));
      slides.forEach((sl, k) => sl.classList.toggle('active', k === i));
      const sim = slides[i]._sim;
      if (sim) {
        if (sim.def.enter) sim.def.enter();
        goStep(step, true);
      }
      const notes = slides[i].querySelector('.notes');
      panel.innerHTML = `<p class="np-num">${i + 1} / ${slides.length}</p>` + (notes ? notes.innerHTML : '');
      setHash();
    }
    function next() {
      const sim = slides[i]._sim;
      if (sim && sim.step < sim.def.steps) goStep(sim.step + 1, reduced);
      else if (i < slides.length - 1) show(i + 1, 0);
    }
    function prev() {
      const sim = slides[i]._sim;
      if (sim && sim.step > 0) goStep(sim.step - 1, true);
      else if (i > 0) { const p = slides[i - 1]._sim; show(i - 1, p ? p.def.steps : 0); }
    }
    function fromHash() {
      const [a, b] = location.hash.slice(1).split('.');
      const n = parseInt(a, 10);
      if (n) show(n - 1, parseInt(b, 10) || 0);
    }

    addEventListener('resize', fit);
    addEventListener('hashchange', fromHash);
    addEventListener('keydown', e => {
      if (e.metaKey || e.ctrlKey || e.altKey) return;
      const k = e.key;
      if (k === 'ArrowRight' || k === 'PageDown' || k === ' ') { e.preventDefault(); next(); }
      else if (k === 'ArrowLeft' || k === 'PageUp') { e.preventDefault(); prev(); }
      else if (k === 'Home') show(0);
      else if (k === 'End') show(slides.length - 1);
      else if (k === 'n' || k === 'N') document.body.classList.toggle('show-notes');
      else if (k === 'p' || k === 'P') document.body.classList.toggle('overview');
      else if (k === 'r' || k === 'R') goStep(0, true);
      else if (k === 'f' || k === 'F') { document.fullscreenElement ? document.exitFullscreen() : document.documentElement.requestFullscreen(); }
    });
    deck.addEventListener('click', e => {
      if (document.body.classList.contains('overview')) {
        const s = e.target.closest('.slide');
        if (s) { document.body.classList.remove('overview'); show(slides.indexOf(s)); }
        return;
      }
      if (e.target.closest('button, a, input, select, label')) return;
      next();
    });

    fit();
    if (location.hash) fromHash(); else show(0);
  });

  function scriptPages(deck, slides) {
    document.body.classList.add('script');
    const st = document.createElement('style');
    st.textContent = '@page{size:A4 portrait;margin:12mm 14mm 12mm}';
    document.head.appendChild(st);
    const tpl = document.getElementById('script-cover');
    if (tpl) deck.before(tpl.content.cloneNode(true));
    const SPK = { 'AIDAOUI Rachida': 'r', 'REZQI Mehdi': 'm', 'BANI Intissar': 'i' };
    let prev = '', sec = 'Ouverture';
    slides.forEach((s, k) => {
      const page = document.createElement('div');
      page.className = 'page';
      s.before(page);
      const n = s.querySelector('.notes');
      const whoEl = n && n.querySelector('.who');
      const who = whoEl ? whoEl.textContent.trim() : '';
      const name = Object.keys(SPK).find(x => who.startsWith(x)) || '';
      page.dataset.spk = SPK[name] || 'm';
      const head = document.createElement('header');
      head.className = 'sp-head';
      head.innerHTML = '<span class="sp-sec"></span><span class="sp-who"></span><span class="sp-num"></span>';
      sec = s.dataset.section || (k === slides.length - 1 ? sec : 'Ouverture');
      head.children[0].textContent = sec;
      head.children[1].textContent = who;
      head.children[2].textContent = (k + 1) + ' / ' + slides.length;
      page.appendChild(head);
      if (name !== prev) {
        const hand = document.createElement('p');
        hand.className = 'sp-hand';
        hand.textContent = k ? 'Relais : ' + name + ' prend la parole' : name + ' ouvre la soutenance';
        page.appendChild(hand);
        prev = name;
      }
      page.appendChild(s);
      if (!n) return;
      if (whoEl) whoEl.remove();
      let step = 0, after = false;
      n.querySelectorAll('p').forEach(p => {
        if (p.classList.contains('tip')) {
          after = true;
          if (p.textContent.startsWith('Appuyer sur')) { p.className = 'cue'; p.textContent = 'Animation : un appui sur → avant chaque phrase numérotée'; }
        } else if (after) { p.classList.add('step'); p.dataset.k = '→ ' + (++step); }
      });
      page.appendChild(n);
    });
  }
})();
