(() => {
  'use strict';
  const $ = id => document.getElementById(id);
  const root = document.documentElement;
  const state = { runs: [], report: null, table: 'windows', limit: 20, chart: null, querying: false, animate: false, timer: null };
  let pendingRun = null;

  /* ---------- formatting ---------- */
  const isNum = value => typeof value === 'number' && Number.isFinite(value);
  const fmt = (value, digits = 0) => isNum(value) ? value.toLocaleString('fr-FR', { maximumFractionDigits: digits }) : 'n/d';
  const kw = value => isNum(value) ? value.toLocaleString('fr-FR', { minimumFractionDigits: 2, maximumFractionDigits: 2 }) + ' kW' : 'n/d';
  const plural = (count, one, many) => `${fmt(count)} ${isNum(count) && Math.abs(count) < 2 ? one : many}`; // French: 0 and 1 are singular
  // Measurement times are historical clock times from the UCI file: parse and print them as written (UTC).
  const parseTime = value => typeof value === 'string' ? Date.parse(value.replace(' ', 'T') + (/[zZ+]/.test(value.slice(19)) ? '' : 'Z')) : NaN;
  const hhmm = ms => new Date(ms).toISOString().slice(11, 16);
  const clock = value => typeof value === 'string' && value.length >= 16 ? value.slice(11, 16) : 'n/d';
  const longDay = day => {
    const ms = Date.parse(day + 'T00:00:00Z');
    return Number.isFinite(ms) ? new Date(ms).toLocaleDateString('fr-FR', { day: 'numeric', month: 'long', year: 'numeric', timeZone: 'UTC' }) : day;
  };
  const shortDay = (day, shift = 0) => {
    const ms = Date.parse(day + 'T00:00:00Z') + shift * 864e5;
    return Number.isFinite(ms) ? new Date(ms).toLocaleDateString('fr-FR', { day: 'numeric', month: 'short', timeZone: 'UTC' }) : day;
  };
  const stamp = date => Number.isFinite(date.getTime()) ? date.toLocaleString('fr-FR', { day: 'numeric', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit' }) : 'date inconnue';

  function runName(run) {
    const match = /-(\d{4})(\d{2})(\d{2})(?:(\d{2})(\d{2})\d{2})?$/.exec(run.run_id);
    if (!match) return { name: run.run_id, when: stamp(new Date(run.modified_at * 1000)) };
    const [, y, m, d, hh, mm] = match;
    const date = new Date(+y, +m - 1, +d, +(hh || 0), +(mm || 0));
    const when = hh ? stamp(date) : date.toLocaleDateString('fr-FR', { day: 'numeric', month: 'short', year: 'numeric' });
    return { name: run.run_id.slice(0, match.index), when };
  }

  /* ---------- network ---------- */
  async function request(url, options = {}) {
    const response = await fetch(url, options);
    let data = null;
    try { data = await response.json(); } catch { /* handled below */ }
    if (!response.ok || !data || typeof data !== 'object') {
      const error = new Error(data?.error || 'Le serveur du tableau de bord ne répond pas correctement.');
      error.status = response.status;
      throw error;
    }
    return data;
  }

  function notice(message, ok = false) {
    $('notice').hidden = !message;
    $('notice').textContent = message || '';
    $('notice').classList.toggle('ok', ok);
  }

  function show(view) {
    for (const id of ['loading', 'results', 'run-error', 'empty-state']) $(id).hidden = id !== view;
  }

  async function loadRuns() {
    $('refresh').disabled = true;
    try {
      const data = await request('/api/runs');
      state.runs = Array.isArray(data.runs) ? data.runs : [];
      const select = $('run-select');
      const previous = state.report?.run_id || select.value;
      select.replaceChildren(...state.runs.map(run => {
        const { name, when } = runName(run);
        const count = Number.isInteger(run.count) ? ` · ${fmt(run.count)} relevés` : '';
        return new Option(`${name} · ${when}${count}`, run.run_id);
      }));
      if (!state.runs.length) {
        select.append(new Option('Aucune expérience', ''));
        select.disabled = true;
        state.report = null;
        show('empty-state');
        updateQueryButton();
        return;
      }
      select.disabled = state.querying;
      if (state.runs.some(run => run.run_id === previous)) select.value = previous;
      await loadRun();
    } catch (error) {
      $('run-error-text').textContent = error.message;
      show('run-error');
    } finally {
      $('refresh').disabled = state.querying;
    }
  }

  async function loadRun({ silent = false } = {}) {
    const runId = $('run-select').value;
    if (!runId) return;
    if (pendingRun) pendingRun.abort();
    const controller = new AbortController();
    pendingRun = controller;
    let timedOut = false;
    const timer = setTimeout(() => { timedOut = true; controller.abort(); }, 15000);
    if (!silent) {
      state.report = null;
      show('loading');
      notice('');
    }
    updateQueryButton();
    try {
      const report = await request('/api/run?run_id=' + encodeURIComponent(runId), { signal: controller.signal });
      const changed = state.report?.run_id !== report.run_id;
      state.report = report;
      if (changed) {
        state.limit = 20;
        const saved = report.queries;
        $('sensor').value = saved?.sensor_id || 'house01';
        $('day').value = saved?.day || (report.fixture?.fixture === 'synthetic' ? '2007-01-01' : '');
        setCommand('idle');
      }
      render();
      show('results');
      if (report.warnings?.length) notice(report.warnings.join(' '));
      else if (!silent) notice('');
    } catch (error) {
      if (error.name === 'AbortError' && !timedOut) return;
      const message = timedOut ? 'Les rapports n’ont pas répondu en 15 secondes.' : error.message;
      if (silent && state.report) notice('Actualisation automatique impossible : ' + message);
      else {
        state.report = null;
        $('run-error-text').textContent = message;
        show('run-error');
      }
    } finally {
      clearTimeout(timer);
      if (pendingRun === controller) pendingRun = null;
      updateQueryButton();
    }
  }

  /* ---------- rendering ---------- */
  function threshold(report) {
    const rows = report.queries?.windows || [];
    const value = rows.find(row => isNum(row.threshold_kw))?.threshold_kw;
    if (!isNum(value)) return null;
    const cal = report.calibration;
    let kind = '';
    if (cal && isNum(cal.calibrated_threshold_kw) && Math.abs(value - cal.calibrated_threshold_kw) < 1e-9) kind = 'calibré';
    else if (cal && isNum(cal.previous_threshold_kw) && Math.abs(value - cal.previous_threshold_kw) < 1e-9) kind = 'illustratif';
    return { value, kind };
  }

  function render() {
    const report = state.report;
    if (!report) return;
    renderIntro(report);
    renderVerdict(report.comparison);
    renderStages(report);
    renderAlerts(report);
    renderChart();
    renderCheck(report);
    renderTable();
  }

  function renderIntro(report) {
    const plan = report.plan;
    const synthetic = report.fixture?.fixture === 'synthetic';
    const limit = threshold(report);
    const { name, when } = runName({ run_id: report.run_id, modified_at: Date.now() / 1000 });
    let title = name;
    if (Number.isInteger(plan?.count)) {
      title = `${fmt(plan.count)} relevés ${synthetic ? 'synthétiques' : 'réels'}`;
      if (limit) title += `, seuil ${fmt(limit.value, 2)} kW`;
    }
    $('run-title').textContent = title;
    const rate = report.producer?.requested_rate;
    const speed = isNum(rate) ? ` dans Kafka à ${fmt(rate)} messages par seconde` : ' dans Kafka';
    let lead = '';
    if (synthetic) lead = `Jeu de test synthétique du projet, rejoué${speed}.`;
    else if (Number.isInteger(plan?.count) && Number.isInteger(plan?.start)) {
      lead = `Lignes ${fmt(plan.start + 1)} à ${fmt(plan.start + plan.count)} du fichier UCI, rejouées${speed}.`;
    }
    const injected = [];
    if (plan?.duplicate_every > 0) injected.push(`un doublon tous les ${fmt(plan.duplicate_every)} relevés`);
    if (plan?.delay_every > 0) injected.push(`un retard de ${fmt(plan.delay_rows)} lignes tous les ${fmt(plan.delay_every)} relevés`);
    if (plan?.spike_line > 0) injected.push(`un pic de ${fmt(plan.spike_kw, 1)} kW ligne ${fmt(plan.spike_line)}`);
    if (injected.length) lead += ` Injecté volontairement : ${injected.join(', ')}.`;
    $('run-summary').textContent = lead.trim() || 'Plan de rejeu non enregistré pour cette expérience.';
    const meta = $('run-meta');
    const code = document.createElement('code');
    code.textContent = report.run_id;
    meta.replaceChildren('Expérience ', code, when && name !== report.run_id ? ` · ${when}` : '',
      state.timer ? ` · actualisé à ${new Date().toLocaleTimeString('fr-FR')}` : '');
  }

  function comparisonOf(comparison) {
    const keys = ['expected_windows', 'stored_windows', 'mismatched_windows'];
    return comparison && keys.every(key => Number.isInteger(comparison[key]) && comparison[key] >= 0) ? comparison : null;
  }

  function renderVerdict(raw) {
    const comparison = comparisonOf(raw);
    const box = $('verdict');
    if (!comparison) {
      box.dataset.state = 'none';
      $('verdict-figure').textContent = 'Pas encore comparé';
      $('verdict-label').textContent = 'Contrôle batch absent';
      $('verdict-detail').textContent = 'Lancez la validation de cette expérience pour produire comparison.json.';
      return;
    }
    const ok = comparison.mismatched_windows === 0 && comparison.expected_windows > 0 && comparison.expected_windows === comparison.stored_windows;
    box.dataset.state = ok ? 'match' : 'mismatch';
    $('verdict-figure').textContent = plural(comparison.mismatched_windows, 'écart', 'écarts');
    $('verdict-label').textContent = ok ? 'Le flux égale le batch' : 'Différence avec le batch';
    $('verdict-detail').textContent = `${fmt(comparison.expected_windows)} fenêtres attendues, ${fmt(comparison.stored_windows)} stockées`;
  }

  function stage(id, figure, caption, sub) {
    const node = $(id);
    const f = node.querySelector('[data-f]');
    f.textContent = isNum(figure) ? fmt(figure) : 'n/d';
    f.classList.toggle('na', !isNum(figure));
    node.querySelector('[data-c]').textContent = caption;
    const s = node.querySelector('[data-s]');
    if (s) s.textContent = sub || '';
  }

  function renderStages(report) {
    const { plan, producer, quality, metrics, comparison, fixture, queries } = report;
    const synthetic = fixture?.fixture === 'synthetic';
    stage('st-source', plan?.count, 'relevés à rejouer',
      Number.isInteger(plan?.start) && !synthetic ? `à partir de la ligne ${fmt(plan.start + 1)}` : synthetic ? 'jeu synthétique' : 'plan absent');
    const sendSub = [isNum(producer?.requested_rate) ? `${fmt(producer.requested_rate)} msg/s demandés` : '',
      producer?.runs > 1 ? `${producer.runs} envois` : ''].filter(Boolean).join(', ');
    stage('st-kafka', producer?.messages_sent, 'messages envoyés', sendSub || (producer ? '' : 'rapport producteur absent'));

    stage('st-spark', quality?.accepted_unique, 'mesures acceptées');
    const delivered = quality?.delivered_messages, accepted = quality?.accepted_unique;
    const duplicates = metrics?.duplicate_rows_dropped, pending = quality?.valid_unique_not_accepted;
    const rejected = [delivered, accepted, duplicates, pending].every(isNum) ? delivered - accepted - duplicates - pending : NaN;
    const tally = [
      ['doublons retirés', duplicates, 'Compteur Spark numDroppedDuplicateRows'],
      ['rejetées', rejected >= 0 ? rejected : NaN, 'Calculé : messages livrés − acceptées − doublons retirés − en attente'],
      ['en attente', pending, 'Valides mais pas encore acceptées au moment du rapport'],
    ];
    $('spark-tally').replaceChildren(...tally.flatMap(([label, value, title]) => {
      const dt = document.createElement('dt'); dt.textContent = label; dt.title = title;
      const dd = document.createElement('dd'); dd.textContent = fmt(value);
      if (isNum(value) && value > 0) dd.className = 'hit';
      return [dt, dd];
    }));
    stage('st-hdfs', delivered, 'messages archivés', 'livraisons et mesures acceptées, relues par le batch');
    const stored = comparison?.stored_windows ?? fixture?.windows;
    const sample = queries?.windows?.find(row => parseTime(row.window_end) > parseTime(row.window_start));
    const span = sample ? Math.round((parseTime(sample.window_end) - parseTime(sample.window_start)) / 6e4) : null;
    stage('st-cassandra', stored, 'fenêtres glissantes stockées', span ? `fenêtres de ${span} min, plus les mesures et alertes` : 'mesures, fenêtres et alertes');
    const alerts = queries?.alerts;
    const board = $('st-board');
    if (Array.isArray(alerts) && queries.day) {
      stage('st-board', alerts.length, alerts.length < 2 ? 'alerte lue' : 'alertes lues', `${queries.sensor_id}, ${longDay(queries.day)}`);
      board.dataset.alerts = String(alerts.length > 0);
    } else {
      stage('st-board', NaN, 'aucune lecture enregistrée', 'utilisez « Lire Cassandra »');
      board.dataset.alerts = 'false';
    }
  }

  function renderAlerts(report) {
    const saved = report.queries;
    const alerts = [...(saved?.alerts || [])].sort((a, b) => String(a.window_start).localeCompare(String(b.window_start)));
    const limit = threshold(report);
    $('alert-total').textContent = saved ? `(${fmt(alerts.length)})` : '';
    const minimum = report.calibration?.min_samples;
    $('alerts-rule').textContent = limit
      ? `Moyenne sur 5 min > ${fmt(limit.value, 2)} kW${Number.isInteger(minimum) ? `, avec au moins ${minimum} mesures` : ''}.`
      : 'Règle visible après une lecture Cassandra.';
    const list = $('alert-list');
    const shown = alerts.slice(0, 60);
    list.replaceChildren(...shown.map(row => {
      const li = document.createElement('li');
      const when = document.createElement('span');
      when.textContent = `${clock(row.window_start)} à ${clock(row.window_end)}`;
      const value = document.createElement('strong');
      value.textContent = kw(row.mean_kw);
      const detail = document.createElement('small');
      detail.textContent = `${plural(row.sample_count, 'mesure', 'mesures')}, pic ${kw(row.max_kw)}`;
      li.append(when, value, detail);
      return li;
    }));
    if (!alerts.length) {
      const li = document.createElement('li');
      li.className = 'none';
      li.textContent = saved ? 'Aucune fenêtre au-dessus du seuil pour cette lecture.' : 'Aucune lecture enregistrée.';
      list.append(li);
    }
    $('alerts-more').hidden = alerts.length <= shown.length;
    $('alerts-more').textContent = `${fmt(alerts.length - shown.length)} autres dans les données brutes.`;
  }

  function renderCheck(report) {
    const comparison = comparisonOf(report.comparison);
    const figures = $('check-figures');
    if (comparison) {
      const items = [
        [comparison.expected_windows, 'fenêtres attendues (batch)'],
        [comparison.stored_windows, 'fenêtres stockées (flux)'],
        [comparison.mismatched_windows, comparison.mismatched_windows < 2 ? 'écart' : 'écarts'],
      ];
      figures.replaceChildren(...items.map(([value, label], index) => {
        const div = document.createElement('div');
        const dt = document.createElement('dt'); dt.textContent = fmt(value);
        const dd = document.createElement('dd'); dd.textContent = label;
        if (index === 2 && value > 0) div.className = 'bad';
        div.append(dt, dd);
        return div;
      }));
      const tolerance = isNum(report.comparison.tolerance) ? ` La tolérance sur les sommes est de ${report.comparison.tolerance.toExponential(0)} kW.` : '';
      $('check-text').textContent = (comparison.mismatched_windows === 0 && comparison.expected_windows === comparison.stored_windows
        ? 'Chaque fenêtre recalculée en batch existe dans Cassandra avec le même nombre de mesures, la même somme et le même état d’alerte.'
        : 'Le flux et le batch ne donnent pas exactement les mêmes fenêtres. Le détail est dans comparison.json.')
        + tolerance + ' Instantané pris après vidage du flux.';
    } else {
      figures.replaceChildren();
      $('check-text').textContent = 'Le rapport de comparaison n’existe pas encore pour cette expérience. Il est produit par la validation batch après le rejeu.';
    }
    const cal = report.calibration, limit = threshold(report), text = $('calibration-text');
    text.hidden = !(cal && limit?.kind);
    if (text.hidden) return;
    const base = cal.baseline || {}, hold = cal.holdout || {};
    const period = base.start && base.end_exclusive ? ` des moyennes du ${shortDay(base.start)} au ${shortDay(base.end_exclusive, -1)} 2006` : '';
    text.textContent = limit.kind === 'calibré'
      ? `Seuil calibré : ${fmt(cal.calibrated_threshold_kw, 2)} kW est le 95e centile (${fmt(cal.baseline_p95_kw, 4)} kW)${period}. Sur la semaine suivante, il déclenche ${fmt(hold.alerts_at_calibrated_threshold)} alertes sur ${fmt(hold.windows)} fenêtres, contre ${fmt(hold.alerts_at_previous_threshold)} avec ${fmt(cal.previous_threshold_kw, 2)} kW.`
      : `Seuil illustratif de ${fmt(limit.value, 2)} kW. La calibration l’a ensuite fixé à ${fmt(cal.calibrated_threshold_kw, 2)} kW, le 95e centile${period}.`;
  }

  /* ---------- raw table ---------- */
  function cell(text, className) {
    const td = document.createElement('td');
    td.textContent = text;
    if (className) td.className = className;
    return td;
  }
  function renderTable() {
    const saved = state.report?.queries;
    const rows = [...(saved?.[state.table] || [])];
    const measurements = state.table === 'measurements';
    const key = measurements ? 'event_time' : 'window_start';
    rows.sort((a, b) => String(a[key]).localeCompare(String(b[key])));
    const headers = measurements ? [['Heure'], ['Puissance (kW)', 'num'], ['Ligne source', 'num'], ['Identifiant']]
      : [['Fenêtre'], ['Moyenne (kW)', 'num'], ['Mesures', 'num'], ['Seuil (kW)', 'num'], ['Alerte']];
    const head = document.createElement('tr');
    head.append(...headers.map(([label, className]) => { const th = document.createElement('th'); th.scope = 'col'; th.textContent = label; if (className) th.className = className; return th; }));
    $('table-head').replaceChildren(head);
    $('table-body').replaceChildren(...rows.slice(0, state.limit).map(row => {
      const tr = document.createElement('tr');
      if (measurements) {
        const id = cell(typeof row.event_id === 'string' ? row.event_id.slice(0, 12) + '…' : 'n/d');
        id.title = row.event_id || '';
        tr.append(cell(clock(row.event_time)), cell(fmt(row.power_kw, 3), 'num'), cell(fmt(row.source_line), 'num'), id);
      } else {
        const alert = typeof row.is_alert === 'boolean' ? (row.is_alert ? 'Oui' : 'Non') : 'n/d';
        tr.append(cell(`${clock(row.window_start)} à ${clock(row.window_end)}`), cell(fmt(row.mean_kw, 3), 'num'), cell(fmt(row.sample_count), 'num'),
          cell(fmt(row.threshold_kw, 2), 'num'), cell(alert, row.is_alert === true ? 'alert-yes' : ''));
      }
      return tr;
    }));
    $('row-count').textContent = plural(rows.length, 'ligne', 'lignes');
    $('raw-context').textContent = saved?.day ? `(${saved.sensor_id}, ${longDay(saved.day)})` : '';
    $('table-empty').hidden = rows.length > 0;
    $('table-empty').textContent = saved ? 'Aucune ligne de ce type pour ce capteur et ce jour.' : 'Aucune lecture Cassandra enregistrée pour cette expérience.';
    $('more').hidden = rows.length <= state.limit;
    $('more').textContent = `Afficher 20 lignes de plus (${fmt(Math.min(state.limit, rows.length))} sur ${fmt(rows.length)})`;
  }

  /* ---------- chart ---------- */
  const SVG = 'http://www.w3.org/2000/svg';
  const svg = (name, attributes = {}, text) => {
    const node = document.createElementNS(SVG, name);
    for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, String(value));
    if (text !== undefined) node.textContent = text;
    return node;
  };
  const niceStep = (span, count) => {
    const raw = span / count, power = 10 ** Math.floor(Math.log10(raw));
    return [1, 2, 2.5, 5, 10].map(step => step * power).find(step => step >= raw) || raw;
  };

  function renderChart() {
    const wrap = $('chart-wrap');
    const width = Math.round(wrap.clientWidth);
    const report = state.report;
    if (!width || !report) return;
    const saved = report.queries || {};
    const measures = (saved.measurements || []).map(row => ({ t: parseTime(row.event_time), v: row.power_kw }))
      .filter(p => Number.isFinite(p.t) && isNum(p.v)).sort((a, b) => a.t - b.t);
    // A sliding mean is known at the end of its window: plot it there.
    const means = (saved.windows || []).map(row => ({ t: parseTime(row.window_end), v: row.mean_kw, row }))
      .filter(p => Number.isFinite(p.t) && isNum(p.v)).sort((a, b) => a.t - b.t);
    const limit = threshold(report);
    const chart = $('chart');
    const present = root.classList.contains('present');
    // In projector mode the chart fits the screen above the command bar.
    const height = width < 520 ? 260 : present ? Math.max(260, Math.min(400, innerHeight - 300)) : 330;
    const left = 46, right = width - (limit ? 16 : 10), top = 34, bottom = height - 30;
    chart.setAttribute('viewBox', `0 0 ${width} ${height}`);
    const all = [...measures, ...means];
    $('chart-empty').hidden = all.length > 0;
    const hint = $('chart-empty').lastElementChild;
    const available = (saved.available || []).filter(item => item && item.sensor_id && item.day).slice(0, 4).map(item => `${item.sensor_id} le ${longDay(item.day)}`);
    hint.textContent = saved.day
      ? `La lecture enregistrée (${saved.sensor_id}, ${longDay(saved.day)}) était vide.${available.length ? ' Données disponibles : ' + available.join(', ') + '.' : ''}`
      : 'Démarrez les services puis utilisez « Lire Cassandra » en bas de l’écran.';
    $('chart-tooltip').hidden = true;
    chart.replaceChildren(svg('title', { id: 'chart-title' }, 'Puissance en kilowatts'),
      svg('desc', { id: 'chart-description' }, all.length
        ? `${measures.length} mesures et ${means.length} moyennes glissantes lues dans Cassandra pour ${saved.sensor_id} le ${longDay(saved.day)}. ${(saved.alerts || []).length} fenêtres en alerte. Les valeurs sont dans les données brutes.`
        : 'Aucune lecture enregistrée.'));
    state.chart = null;
    $('legend-threshold').textContent = limit ? `Seuil ${fmt(limit.value, 2)} kW${limit.kind ? ' (' + limit.kind + ')' : ''}` : 'Seuil d’alerte';
    $('chart-context').textContent = saved.day ? `${saved.sensor_id}, ${longDay(saved.day)} (heures du fichier source)` : 'Aucune lecture Cassandra enregistrée pour cette expérience.';
    const captured = saved.captured_at_utc ? new Date(saved.captured_at_utc) : null;
    $('chart-foot').textContent = all.length
      ? `Lecture Cassandra enregistrée le ${stamp(captured)} : ${plural(measures.length, 'mesure', 'mesures')}, ${plural(means.length, 'fenêtre', 'fenêtres')}. Chaque moyenne est placée à la fin de sa fenêtre.`
      : '';
    if (!all.length) return;

    const t0 = Math.min(...all.map(p => p.t)), t1 = Math.max(...all.map(p => p.t));
    const top_v = Math.max(...all.map(p => p.v), limit?.value || 0);
    const step = niceStep(top_v, 4);
    const vmax = Math.ceil(top_v * 1.05 / step) * step || 1;
    const x = t => t1 === t0 ? (left + right) / 2 : left + (t - t0) / (t1 - t0) * (right - left);
    const y = v => bottom - v / vmax * (bottom - top);

    for (let v = 0; v <= vmax + 1e-9; v += step) {
      chart.append(svg('line', { x1: left, x2: right, y1: y(v), y2: y(v), stroke: v === 0 ? '#141419' : '#e4e4ef', 'stroke-width': v === 0 ? 1.5 : 1 }),
        svg('text', { class: 'tick', x: left - 8, y: y(v) + 4, 'text-anchor': 'end' }, fmt(v, 1)));
    }
    chart.append(svg('text', { class: 'tick', x: left - 8, y: top - 12, 'text-anchor': 'end' }, 'kW'));
    const minutes = (t1 - t0) / 6e4;
    const tickMin = [5, 10, 15, 30, 60, 120, 180, 240, 360].find(m => minutes / m <= (width < 520 ? 4 : 8)) || 720;
    for (let t = Math.ceil(t0 / (tickMin * 6e4)) * tickMin * 6e4; t <= t1; t += tickMin * 6e4) {
      chart.append(svg('line', { x1: x(t), x2: x(t), y1: bottom, y2: bottom + 5, stroke: '#141419' }),
        svg('text', { class: 'tick', x: x(t), y: height - 8, 'text-anchor': 'middle' }, hhmm(t)));
    }

    const path = (points, gapMs) => points.map((p, i) => `${i && p.t - points[i - 1].t <= gapMs ? 'L' : 'M'}${x(p.t).toFixed(1)},${y(p.v).toFixed(1)}`).join('');
    if (measures.length > 1) chart.append(svg('path', { d: path(measures, 3 * 6e4), fill: 'none', stroke: '#9d9dbd', 'stroke-width': 1.5, 'stroke-linejoin': 'round' }));
    else measures.forEach(p => chart.append(svg('circle', { cx: x(p.t), cy: y(p.v), r: 3, fill: '#9d9dbd' })));
    if (limit) {
      chart.append(svg('line', { x1: left, x2: right, y1: y(limit.value), y2: y(limit.value), stroke: '#b91c1c', 'stroke-width': 2, 'stroke-dasharray': '7 5' }),
        svg('text', { class: 'threshold-label', x: right, y: y(limit.value) - 7, 'text-anchor': 'end' }, `seuil ${fmt(limit.value, 2)} kW`));
    }
    if (means.length > 1) {
      const line = svg('path', { class: 'mean', d: path(means, 3 * 6e4), fill: 'none', stroke: '#1616be', 'stroke-width': 3, 'stroke-linejoin': 'round', 'stroke-linecap': 'round' });
      chart.append(line);
      line.style.setProperty('--len', Math.ceil(line.getTotalLength()));
    }
    const alerts = means.filter(p => p.row.is_alert === true);
    const r = alerts.length > 120 ? 2.6 : 4;
    alerts.forEach(p => chart.append(svg('circle', { cx: x(p.t), cy: y(p.v), r, fill: '#b91c1c', stroke: '#fff', 'stroke-width': 1.2 })));
    chart.classList.toggle('draw', state.animate);
    state.animate = false;
    const cursor = svg('line', { y1: top, y2: bottom, stroke: '#141419', 'stroke-width': 1, opacity: 0 });
    chart.append(cursor);
    state.chart = { measures, means, x, width, cursor };
  }

  function nearest(points, t) {
    let best = null;
    for (const p of points) if (!best || Math.abs(p.t - t) < Math.abs(best.t - t)) best = p;
    return best;
  }
  $('chart').addEventListener('pointermove', event => {
    const c = state.chart;
    if (!c) return;
    const bounds = $('chart').getBoundingClientRect();
    const px = (event.clientX - bounds.left) / bounds.width * c.width;
    const all = [...c.measures, ...c.means];
    const pick = all.reduce((best, p) => Math.abs(c.x(p.t) - px) < Math.abs(c.x(best.t) - px) ? p : best);
    const m = nearest(c.measures, pick.t), w = nearest(c.means, pick.t);
    const tip = $('chart-tooltip');
    const lines = [`<b>${hhmm(pick.t)}</b>`];
    if (m && Math.abs(m.t - pick.t) < 6e4) lines.push(`mesure ${kw(m.v)}`);
    if (w && Math.abs(w.t - pick.t) < 6e4) lines.push(`moyenne ${kw(w.v)}` + (w.row.is_alert ? ' <span class="t-alert">alerte</span>' : ''));
    tip.innerHTML = lines.join('<br>'); // only numbers and fixed words, built above
    tip.hidden = false;
    const xPos = c.x(pick.t) / c.width * bounds.width;
    tip.style.transform = `translate(${Math.min(Math.max(xPos + 12, 0), bounds.width - tip.offsetWidth)}px, 8px)`;
    c.cursor.setAttribute('x1', c.x(pick.t)); c.cursor.setAttribute('x2', c.x(pick.t)); c.cursor.setAttribute('opacity', .35);
  });
  $('chart').addEventListener('pointerleave', () => {
    $('chart-tooltip').hidden = true;
    state.chart?.cursor.setAttribute('opacity', 0);
  });

  /* ---------- live Cassandra read ---------- */
  function setCommand(kind, text) {
    $('cmd-state').dataset.state = kind;
    const saved = state.report?.queries;
    const titles = { idle: 'Cassandra', reading: 'Lecture en cours', ok: 'Lecture réussie', stopped: 'Services arrêtés', error: 'Lecture impossible', empty: 'Aucune donnée' };
    $('cmd-title').textContent = titles[kind] || 'Cassandra';
    if (kind === 'idle') text = saved?.captured_at_utc
      ? `Dernière lecture enregistrée le ${stamp(new Date(saved.captured_at_utc))}. Elle reste affichée même services arrêtés.`
      : 'Lecture à la demande, services démarrés. Choisissez un capteur et un jour.';
    $('cmd-text').textContent = text || '';
  }
  function updateQueryButton() {
    $('query').disabled = state.querying || !state.report;
    $('query').textContent = state.querying ? 'Lecture…' : 'Lire Cassandra';
  }

  $('query').addEventListener('click', async () => {
    if (!state.report || state.querying) return;
    const runId = state.report.run_id;
    const sensor = $('sensor').value.trim(), day = $('day').value;
    if (!sensor || !day || !$('sensor').checkValidity() || !$('day').checkValidity()) {
      setCommand('error', 'Renseignez un capteur (lettres, chiffres, - ou _) et un jour avant la lecture.');
      (!day ? $('day') : $('sensor')).focus();
      return;
    }
    state.querying = true;
    updateQueryButton();
    $('run-select').disabled = true;
    $('refresh').disabled = true;
    setCommand('reading', `${sensor}, ${longDay(day)}. Requête envoyée au conteneur Jupyter…`);
    try {
      const data = await request('/api/query', { method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ run_id: runId, sensor, day }), signal: AbortSignal.timeout(30000) });
      if (state.report?.run_id !== runId) return;
      state.report.queries = data;
      state.limit = 20;
      if (!data.measurements.length && !data.windows.length) {
        const available = (data.available || []).slice(0, 6).map(item => `${item.sensor_id} le ${item.day}`).join(', ');
        render();
        setCommand('empty', `Rien pour ${sensor} le ${longDay(day)}. ${available ? 'Disponible : ' + available + '.' : 'Cette expérience ne contient encore aucune mesure.'}`);
      } else {
        state.animate = true;
        render();
        setCommand('ok', `${new Date().toLocaleTimeString('fr-FR', { hour: '2-digit', minute: '2-digit' })} : ${plural(data.measurements.length, 'mesure', 'mesures')}, ${plural(data.windows.length, 'fenêtre', 'fenêtres')}, ${plural(data.alerts.length, 'alerte', 'alertes')}. Lecture enregistrée.`);
      }
    } catch (error) {
      if (error.name === 'TimeoutError') setCommand('error', 'Cassandra n’a pas répondu en 30 secondes. Les résultats enregistrés restent affichés.');
      else if (error.status === 503) setCommand('stopped', 'Lancez make up-dev dans VS Code, attendez Cassandra, puis relancez. Les résultats enregistrés restent affichés.');
      else setCommand('error', error.message);
    } finally {
      state.querying = false;
      updateQueryButton();
      $('run-select').disabled = !state.runs.length;
      $('refresh').disabled = false;
    }
  });

  /* ---------- controls ---------- */
  $('refresh').addEventListener('click', loadRuns);
  $('retry').addEventListener('click', loadRuns);
  $('run-select').addEventListener('change', () => loadRun());
  $('auto').addEventListener('change', event => {
    clearInterval(state.timer);
    state.timer = event.target.checked ? setInterval(() => {
      if (!state.querying && !document.hidden && !pendingRun) loadRun({ silent: true });
    }, 5000) : null;
    if (state.report) renderIntro(state.report);
  });
  function setPresent(on) {
    root.classList.toggle('present', on);
    $('present').setAttribute('aria-pressed', String(on));
    try { localStorage.setItem('energy-present', on ? '1' : '0'); } catch { /* storage blocked: mode not remembered */ }
    renderChart();
  }
  $('present').addEventListener('click', () => setPresent(!root.classList.contains('present')));
  try { if (localStorage.getItem('energy-present') === '1') setPresent(true); } catch { /* ignore */ }
  document.querySelectorAll('[data-table]').forEach(button => button.addEventListener('click', () => {
    state.table = button.dataset.table;
    state.limit = 20;
    document.querySelectorAll('[data-table]').forEach(item => item.setAttribute('aria-pressed', String(item === button)));
    renderTable();
  }));
  $('more').addEventListener('click', () => { state.limit += 20; renderTable(); });
  let width = 0;
  new ResizeObserver(entries => {
    const next = Math.round(entries[0].contentRect.width);
    if (next !== width) { width = next; renderChart(); }
  }).observe($('chart-wrap'));
  loadRuns();
})();
