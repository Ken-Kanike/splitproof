// Entry point: loads the engine, runs the clock and draws the cluster.

import { loadEngine } from './js/engine.js';
import { Stage } from './js/stage.js';
import { Logs } from './js/logs.js';
import { describe, showHeadline, showVerdict } from './js/panels.js';
import { $, clock, setAttr, setText } from './js/dom.js';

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

const stage = new Stage({ onServer() {}, onCut() {} });
const logs = new Logs();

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
  setText($('clock'), clock(state.time));
}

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

// ---- Starting ---------------------------------------------------------------

function startCluster() {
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
