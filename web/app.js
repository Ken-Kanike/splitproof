// Entry point: loads the engine, runs the clock and connects the controls.
//
// The page never changes the cluster by itself. Every button, slider, drawn
// line and guided run goes through perform(), which hands one action to the
// engine. The engine records it, and that recording is what a shared link
// contains.

import { loadEngine } from './js/engine.js';
import { SERVERS } from './js/geometry.js';
import { Stage } from './js/stage.js';
import { Logs } from './js/logs.js';
import { ScenarioRunner } from './js/scenarios.js';
import { describe, resetPanels, showData, showEvents, showHeadline, showRequests, showVerdict } from './js/panels.js';
import { describeTrial, TRIALS } from './js/trials.js';
import { $, announce, clock, setAttr, setEnabled, setText, toast } from './js/dom.js';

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
let wasReplaying = false;
let trialCaught = false;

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
const runner = new ScenarioRunner({
  perform: (action) => perform(action, { byRun: true }),
  onChange: showRun,
});

// ---- Actions ----------------------------------------------------------------

// Hands one action to the engine and shows the result right away. Returns
// true if the engine accepted it.
function perform(action, { byRun = false } = {}) {
  if (!engine || !state) return false;
  if (state.replay.active) {
    toast('This is a replay. Skip to its end to take over.');
    return false;
  }
  let result;
  try {
    result = engine.act(action);
  } catch (error) {
    fail('The simulation stopped unexpectedly', error);
    return false;
  }
  if (result.error) {
    if (!byRun) toast(result.error);
    return false;
  }
  if (!byRun) {
    // The visitor has taken over, so a guided run would only get in the way.
    runner.stop('interrupted');
    readState();
    wake();
  }
  return true;
}

// ---- Clock ------------------------------------------------------------------

function readState() {
  state = engine.state();
  simTime = state.time;
  lastRead = performance.now();
  runner.tick(state);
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
  if (!runner.running) showHeadline(describe(state));
  showVerdict(state.verdict, state.bug !== '' && !state.fixed);
  renderTrial();
  showRequests(state.ops);
  showEvents(state.events);
  showData(state.data);
  renderControls();
  renderReplay();
}

function renderControls() {
  setText($('clock'), clock(state.time));
  // During a replay the recorded actions are in charge.
  const free = !state.replay.active;

  setEnabled($('kill-leader'), free && state.leader > 0);
  setText($('kill-leader'), state.leader > 0 ? 'Kill the leader' : 'No leader yet');

  const isCut = state.side.length > 0;
  setEnabled($('cut'), free);
  setEnabled($('chaos'), free);
  setText($('cut'), isCut ? 'Heal the network' : 'Cut the network');
  setAttr($('cut'), 'aria-expanded', !isCut && cutTrayOpen);
  if (isCut && cutTrayOpen) openCutTray(false);

  const chaosLeft = Math.ceil((state.chaosUntil - state.time) / 1000);
  const chaos = state.chaosUntil > 0 && chaosLeft > 0;
  if (state.bug) setText($('chaos'), chaos ? 'Stop the trouble' : 'Start the trouble');
  else setText($('chaos'), chaos ? `Stop chaos (${chaosLeft} s)` : 'Chaos for 30 s');
  setAttr($('chaos'), 'aria-pressed', chaos);

  const broken = isCut || state.nodes.some((n) => !n.up);
  setEnabled($('repair'), free && (broken || chaos));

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

function renderTrial() {
  const trial = describeTrial(state);
  $('trial').hidden = trial === null;
  for (const button of document.querySelectorAll('[data-bug]')) {
    setAttr(button, 'aria-pressed', button.dataset.bug === state.bug && !state.fixed);
  }
  if (!trial) return;
  const caught = !state.fixed && state.verdict.status === 'violation';
  setAttr($('trial'), 'data-caught', caught);
  setText($('trial-title'), trial.title);
  setText($('trial-text'), trial.text);
  setText($('trial-switch'), trial.other);
  setEnabled($('trial-switch'), !state.replay.active);
  setEnabled($('trial-end'), !state.replay.active);
  if (caught && !trialCaught) {
    // Stop here, so that the moment stays on the screen.
    setPaused(true);
    announce(`${trial.title} ${trial.text}`);
  }
  trialCaught = caught;
}

function renderReplay() {
  const { active, end } = state.replay;
  if (active) {
    wasReplaying = true;
    setAttr($('replay'), 'data-state', 'running');
    setText($('replay-text'), `Replaying a shared run, ${clock(state.time, false)} of ${clock(end, false)}`);
    setText($('replay-button'), 'Skip to the end');
    $('replay').hidden = false;
  } else if (wasReplaying) {
    wasReplaying = false;
    setAttr($('replay'), 'data-state', 'over');
    // The link carries a hash of the original run, so the page can tell whether
    // this one took exactly the same course.
    const ending = state.replay.matched
      ? 'The replay has ended and matched the original, message for message. The cluster is yours now.'
      : 'The replay has ended. The link comes from an older version of this page, so this run went differently.';
    setText($('replay-text'), ending);
    setText($('replay-button'), 'Close');
    announce(ending);
  }
}

// ---- Guided runs ------------------------------------------------------------

const RUN_ENDINGS = {
  finished: 'That was the whole run. The cluster is yours again.',
  stuck: 'This run took an unusual turn and was stopped. Try it again.',
};

function showRun(run, reason) {
  const headline = $('headline');
  for (const button of document.querySelectorAll('[data-run]')) {
    const isThis = run !== null && run.id === button.dataset.run;
    setAttr(button, 'aria-pressed', isThis);
    setText(button.querySelector('.run-verb'), isThis ? 'Stop' : 'Watch');
  }
  $('run-stop').hidden = run === null;
  if (run) {
    showHeadline({ key: `run ${run.id} ${run.step}`, tone: 'run', title: run.text, text: `${run.name}, part ${run.step} of ${run.steps}` });
  } else {
    headline.dataset.tone = 'working';
    if (state) showHeadline(describe(state));
    if (RUN_ENDINGS[reason]) toast(RUN_ENDINGS[reason]);
  }
}

for (const button of document.querySelectorAll('[data-run]')) {
  button.addEventListener('click', () => {
    if (!state) return;
    if (state.replay.active) {
      toast('This is a replay. Skip to its end to take over.');
      return;
    }
    if (runner.running && runner.current.id === button.dataset.run) {
      runner.stop();
      return;
    }
    // The guided runs explain how correct servers behave.
    if (state.bug) startCluster('');
    openCutTray(false);
    setPaused(false);
    stage.killedOnce = true;
    runner.start(button.dataset.run, state);
    // On a phone the button is far below the table that it starts.
    $('demo').scrollIntoView({ block: 'start', behavior: stage.reducedMotion.matches ? 'auto' : 'smooth' });
  });
}

$('run-stop').addEventListener('click', () => runner.stop());

// ---- Breaking the code ------------------------------------------------------

// Starts servers with a known mistake, or correct ones with the same trouble.
// With the same seed, both runs begin alike.
function startTrial(bug, fixed, seed) {
  startCluster('', { seed, bug, fixed });
  perform({ type: 'chaos' });
  $('main').scrollIntoView({ block: 'start', behavior: stage.reducedMotion.matches ? 'auto' : 'smooth' });
}

for (const button of document.querySelectorAll('[data-bug]')) {
  button.addEventListener('click', () => {
    if (engine) startTrial(button.dataset.bug, false);
  });
}

$('trial-switch').addEventListener('click', () => {
  if (state && TRIALS[state.bug] && !state.replay.active) startTrial(state.bug, !state.fixed, state.seed);
});
$('trial-end').addEventListener('click', () => {
  if (state && !state.replay.active) startCluster('');
});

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
  if (state.replay.active || state.side.length) perform({ type: 'heal' });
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

// ---- Sharing ----------------------------------------------------------------

$('share').addEventListener('click', async () => {
  if (!engine) return;
  const { replay, error } = engine.share();
  if (error || !replay) {
    toast(error || 'This run could not be turned into a link.');
    return;
  }
  const link = `${location.origin}${location.pathname}${location.search}#r=${replay}`;
  try {
    await navigator.clipboard.writeText(link);
    toast('Link copied. It replays this run exactly, from the start until now.');
  } catch {
    // Clipboard access can be blocked, so offer the link for copying by hand.
    $('share-link').value = link;
    $('share-dialog').showModal();
    $('share-link').select();
  }
});

$('replay-button').addEventListener('click', () => {
  if (state && state.replay.active) {
    engine.advance(state.replay.end - state.time + 1);
    readState();
  } else {
    $('replay').hidden = true;
  }
});

$('new-run').addEventListener('click', () => { if (engine) startCluster(''); });

// Opening another shared link in the same tab only changes the hash.
addEventListener('hashchange', () => { if (engine && location.hash.startsWith('#r=')) startCluster(sharedRun()); });

function sharedRun() {
  return location.hash.startsWith('#r=') ? location.hash.slice(3) : '';
}

// A paused table is not redrawn by itself.
addEventListener('themechange', () => wake());

// ---- Starting ---------------------------------------------------------------

function startCluster(replay, { seed, bug = '', fixed = false } = {}) {
  runner.stop('interrupted');
  openCutTray(false);
  resetPanels();
  stage.reset();
  wasReplaying = false;
  trialCaught = false;
  $('replay').hidden = true;

  let replaying = false;
  if (replay) {
    const result = engine.load(replay);
    replaying = !result.error;
    if (result.error) {
      setAttr($('replay'), 'data-state', 'over');
      setText($('replay-text'), 'This shared link is damaged or cut short, so here is a fresh cluster instead.');
      setText($('replay-button'), 'Close');
      $('replay').hidden = false;
    }
  }
  if (!replaying) {
    engine.create(seed ?? crypto.getRandomValues(new Uint32Array(1))[0], { bug, fixed });
    // The old link no longer describes what is on the screen.
    if (location.hash.startsWith('#r=')) history.replaceState(null, '', location.pathname + location.search);
  }
  warmUp();
  setPaused(false);
}

// The first election takes a few seconds in which there is nothing to see.
// Run it ahead of time, so that the visitor meets a working cluster.
function warmUp() {
  state = engine.state();
  if (!state.traffic && !state.replay.active) engine.act({ type: 'traffic', on: true });
  for (let i = 0; i < 200 && state.leader === 0; i++) {
    if (state.replay.active && state.time + 100 > state.replay.end) break;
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
    startCluster(sharedRun());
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
