// Entry point: loads the engine, runs the clock and connects the controls.
//
// The page never changes the cluster by itself. Every button, slider and drawn
// line goes through perform(), which hands one action to the engine.

import { loadEngine } from './js/engine.js';
import { SERVERS } from './js/geometry.js';
import { Stage } from './js/stage.js';
import { Logs } from './js/logs.js';
import { describe, resetPanels, showData, showEvents, showHeadline, showRequests, showVerdict } from './js/panels.js';
import { $, clock, setAttr, setEnabled, setText, toast } from './js/dom.js';

// The canvas is redrawn every frame, but reading the state means building and
// parsing JSON, so that happens about 30 times a second. In between, messages
// move smoothly because each one carries its start and arrival time.
const READ_INTERVAL_MS = 30;
// After a slow frame or a pause of the tab the simulation continues where it
// was, and does not race to make up for the lost time.
const LONGEST_FRAME_MS = 50;

let engine = null;
let state = null;
let paused = false;
let speed = 1;
let simTime = 0;
let lastFrame = 0;
let lastRead = 0;
let frameRequest = 0;
let stageVisible = true;
let cutTrayOpen = false;
let otherSide = new Set();

const stage = new Stage({
  onServer(id) {
    if (!state) return;
    const up = state.nodes[id - 1].up;
    if (perform({ type: up ? 'crash' : 'restart', node: id }) && up) stage.killedOnce = true;
  },
  onCut(side) {
    if (perform({ type: 'partition', side })) openCutTray(false);
  },
});
const logs = new Logs();

// ---- Actions ----------------------------------------------------------------

// Hands one action to the engine and shows the result right away. Returns
// true if the engine accepted it.
function perform(action) {
  if (!engine || !state) return false;
  let result;
  try {
    result = engine.act(action);
  } catch (error) {
    fail('The simulation stopped unexpectedly', error);
    return false;
  }
  if (result.error) {
    toast(result.error);
    return false;
  }
  readState();
  wake();
  return true;
}

// ---- Clock ------------------------------------------------------------------

function readState() {
  state = engine.state();
  simTime = state.time;
  lastRead = performance.now();
  render();
}

function frame(now) {
  frameRequest = 0;
  // A frame's timestamp can lie slightly before the moment it was asked for.
  const elapsed = Math.max(0, Math.min(LONGEST_FRAME_MS, now - lastFrame));
  lastFrame = now;
  try {
    if (!paused) {
      engine.advance(elapsed * speed);
      simTime += elapsed * speed;
      if (now - lastRead >= READ_INTERVAL_MS) readState();
    }
  } catch (error) {
    fail('The simulation stopped unexpectedly', error);
    return;
  }
  const stillMoving = stageVisible && (!paused || stage.dirty) ? stage.draw(now, simTime) : false;
  if (!paused || stillMoving || stage.dirty) wake();
}

// Asks for the next frame. While the simulation is paused and nothing moves,
// nobody calls this and the page uses no processor time at all.
function wake() {
  if (frameRequest || document.hidden || !engine) return;
  frameRequest = requestAnimationFrame(frame);
}

document.addEventListener('visibilitychange', () => {
  if (document.hidden) {
    cancelAnimationFrame(frameRequest);
    frameRequest = 0;
  } else {
    lastFrame = performance.now();
    wake();
  }
});

new IntersectionObserver(([entry]) => {
  stageVisible = entry.isIntersecting;
}).observe($('stage'));

// ---- Rendering --------------------------------------------------------------

function render() {
  stage.update(state);
  logs.update(state);
  showHeadline(describe(state));
  showVerdict(state.verdict);
  showRequests(state.ops);
  showEvents(state.events);
  showData(state.data);
  renderControls();
}

function renderControls() {
  setText($('clock'), clock(state.time));

  setEnabled($('kill-leader'), state.leader > 0);
  setText($('kill-leader'), state.leader > 0 ? 'Kill the leader' : 'No leader yet');

  const isCut = state.side.length > 0;
  setEnabled($('cut'), true);
  setEnabled($('chaos'), true);
  setText($('cut'), isCut ? 'Heal the network' : 'Cut the network');
  setAttr($('cut'), 'aria-expanded', !isCut && cutTrayOpen);
  if (isCut && cutTrayOpen) openCutTray(false);

  const chaosLeft = Math.ceil((state.chaosUntil - state.time) / 1000);
  const chaos = state.chaosUntil > 0 && chaosLeft > 0;
  setText($('chaos'), chaos ? `Stop chaos (${chaosLeft} s)` : 'Chaos for 30 s');
  setAttr($('chaos'), 'aria-pressed', chaos);

  const broken = isCut || state.nodes.some((n) => !n.up);
  setEnabled($('repair'), broken || chaos);

  if ($('auto-traffic').checked !== state.traffic) $('auto-traffic').checked = state.traffic;
  syncSlider($('loss'), $('loss-value'), state.loss, '%');
  syncSlider($('delay'), $('delay-value'), state.delay, ' ms');
}

// Follows the engine, except while the visitor is dragging the slider.
function syncSlider(input, output, value, unit) {
  if (input.dataset.dragging === 'true') return;
  if (input.valueAsNumber !== value) input.value = value;
  setText(output, `${value}${unit}`);
}

// ---- Main controls ----------------------------------------------------------

$('kill-leader').addEventListener('click', () => {
  if (!state || !state.leader) return;
  if (perform({ type: 'crash', node: state.leader })) stage.killedOnce = true;
});

$('repair').addEventListener('click', () => {
  if (!state) return;
  const working = state.nodes.every((n) => n.up) && state.side.length === 0 && state.chaosUntil === 0;
  if (!working) perform({ type: 'calm' });
});

$('chaos').addEventListener('click', () => {
  const running = $('chaos').getAttribute('aria-pressed') === 'true';
  perform({ type: running ? 'calm' : 'chaos' });
});

$('cut').addEventListener('click', () => {
  if (!state) return;
  if (state.side.length) perform({ type: 'heal' });
  else openCutTray(!cutTrayOpen);
});

function openCutTray(open) {
  cutTrayOpen = open;
  $('cut-tray').hidden = !open;
  setAttr($('cut'), 'aria-expanded', open);
  if (open) {
    // Suggest the most interesting cut: the leader ends up on the small side.
    const leader = state.leader || 1;
    otherSide = new Set([leader, (leader % SERVERS.length) + 1]);
  }
  showSides();
  if (open) document.querySelector('[data-side-of]').focus({ preventScroll: true });
}

function showSides() {
  for (const button of document.querySelectorAll('[data-side-of]')) {
    const id = Number(button.dataset.sideOf);
    const isOther = otherSide.has(id);
    setAttr(button, 'aria-pressed', isOther);
    setText(button.querySelector('.side-letter'), isOther ? 'B' : 'A');
    setAttr(button, 'aria-label', `Server ${id}, side ${isOther ? 'B' : 'A'}`);
  }
  const valid = otherSide.size > 0 && otherSide.size < SERVERS.length;
  setEnabled($('cut-now'), valid);
  stage.showPreview(cutTrayOpen ? [...otherSide] : null);
  wake();
}

for (const button of document.querySelectorAll('[data-side-of]')) {
  button.addEventListener('click', () => {
    const id = Number(button.dataset.sideOf);
    if (!otherSide.delete(id)) otherSide.add(id);
    showSides();
  });
}

$('cut-now').addEventListener('click', () => {
  if (otherSide.size === 0 || otherSide.size === SERVERS.length) {
    toast('Put at least one server on each side.');
    return;
  }
  if (perform({ type: 'partition', side: [...otherSide].sort() })) {
    openCutTray(false);
    $('cut').focus({ preventScroll: true });
  }
});

function cancelCut() {
  openCutTray(false);
  $('cut').focus({ preventScroll: true });
}

$('cut-cancel').addEventListener('click', cancelCut);
$('cut-tray').addEventListener('keydown', (event) => { if (event.key === 'Escape') cancelCut(); });

// ---- Time controls ----------------------------------------------------------

function setPaused(value) {
  paused = value;
  setText($('pause-label'), paused ? 'Play' : 'Pause');
  setAttr($('pause'), 'data-paused', paused);
  if (!paused) setText($('step-text'), '');
  lastFrame = performance.now();
  wake();
}

$('pause').addEventListener('click', () => { if (engine) setPaused(!paused); });

$('step').addEventListener('click', () => {
  if (!engine) return;
  if (!paused) setPaused(true);
  const { text } = engine.step();
  setText($('step-text'), text || 'Nothing is waiting to happen');
  readState();
  wake();
});

$('speed').addEventListener('change', (event) => { speed = Number(event.target.value); });

for (const [id, unit, toAction] of [
  ['loss', '%', (value) => ({ type: 'loss', percent: value })],
  ['delay', ' ms', (value) => ({ type: 'delay', ms: value })],
]) {
  const input = $(id);
  input.addEventListener('input', () => {
    input.dataset.dragging = 'true';
    setText($(`${id}-value`), `${input.value}${unit}`);
  });
  // Only the final position is sent, so that a drag is one recorded action.
  input.addEventListener('change', () => {
    input.dataset.dragging = 'false';
    perform(toAction(input.valueAsNumber));
  });
}

$('auto-traffic').addEventListener('change', (event) => {
  if (!perform({ type: 'traffic', on: event.target.checked })) event.target.checked = !event.target.checked;
});

// ---- Writing and reading by hand --------------------------------------------

$('request-form').addEventListener('submit', (event) => {
  event.preventDefault();
  const kind = event.submitter ? event.submitter.value : 'put';
  const key = $('key').value.trim();
  if (!key) {
    toast('Type a key first.');
    $('key').focus();
    return;
  }
  const action = { type: kind, key };
  if (kind === 'put') action.value = $('value').value;
  perform(action);
});

$('new-run').addEventListener('click', () => { if (engine) startCluster(); });

// ---- Starting ---------------------------------------------------------------

function startCluster() {
  openCutTray(false);
  resetPanels();
  stage.reset();
  engine.create(crypto.getRandomValues(new Uint32Array(1))[0]);
  warmUp();
  setPaused(false);
}

// The first election takes a few seconds in which there is nothing to see.
// Run it ahead of time, so that the visitor meets a working cluster.
function warmUp() {
  state = engine.state();
  engine.act({ type: 'traffic', on: true });
  for (let i = 0; i < 200 && state.leader === 0; i++) {
    engine.advance(100);
    state = engine.state();
  }
  readState();
}

function showLoading(fraction, bytes) {
  stage.showLoading(fraction);
  const megabytes = (bytes / 1e6).toFixed(1);
  setText($('loading-text'), fraction === null
    ? `Loading the simulation${bytes ? `, ${megabytes} MB so far` : ''}`
    : `Loading the simulation, ${Math.round(fraction * 100)}%`);
}

function fail(title, error) {
  // Kept in the console on purpose, because the page only shows a summary.
  console.error(error);
  engine = null;
  state = null;
  cancelAnimationFrame(frameRequest);
  frameRequest = 0;
  document.body.dataset.phase = 'failed';
  showHeadline({ key: 'failed', tone: 'stopped', title, text: 'Check your connection and try again. The explanation further down works without it.' });
  $('retry').hidden = false;
}

async function start({ retry = false } = {}) {
  document.body.dataset.phase = 'loading';
  $('retry').hidden = true;
  showLoading(null, 0);
  showHeadline({ key: 'loading', tone: 'busy', title: 'Getting five servers ready', text: 'The database is being loaded into this browser tab.' });
  try {
    engine = await loadEngine(showLoading, { retry });
    stage.doneLoading();
    startCluster();
    document.body.dataset.phase = 'running';
  } catch (error) {
    fail('The simulation could not be loaded', error);
  }
}

$('retry').addEventListener('click', () => {
  // A simulation that broke while running can only be replaced by a new page.
  if (globalThis.splitproof) location.reload();
  else start({ retry: true });
});

start();
