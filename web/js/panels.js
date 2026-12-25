// Everything on the page that reports in words: the headline next to the
// table, the checker's verdict, the recent requests, the event feed and the
// stored data.

import { MAJORITY } from './geometry.js';
import { $, announce, clock, make, plural, setAttr, setText } from './dom.js';

const FEED_LENGTH = 40;

// ---- The headline -----------------------------------------------------------

// Describes the cluster in one sentence and one short explanation.
export function describe(state) {
  const up = state.nodes.filter((n) => n.up);
  const onSide = up.filter((n) => state.side.includes(n.id)).length;
  const together = Math.max(onSide, up.length - onSide);
  const isCut = state.side.length > 0 && state.side.length < state.nodes.length;

  if (!state.available) {
    return {
      key: `refusing ${together}`,
      tone: 'stopped',
      title: 'Writes are refused, on purpose',
      text: `${together === 1 ? 'Only 1 server is' : `At most ${together} servers are`} in touch, and it takes ${MAJORITY} to agree. Refusing is safer than losing data. ${isCut ? 'Heal the network' : 'Restart a server'} to continue.`,
    };
  }
  if (!state.leader) {
    return {
      key: 'electing',
      tone: 'busy',
      title: 'Choosing a new leader',
      text: `Nobody has heard from a leader for a while. One server asks the others for votes and needs ${MAJORITY}, counting its own.`,
    };
  }
  if (isCut) {
    return {
      key: `cut ${state.leader} ${together}`,
      tone: 'working',
      title: `Server ${state.leader} leads the larger side`,
      text: `${together} servers can still agree, so writes go on there. The other side confirms nothing until the network is healed.`,
    };
  }
  if (up.length < state.nodes.length) {
    return {
      key: `short ${state.leader} ${up.length}`,
      tone: 'working',
      title: `Server ${state.leader} leads, ${up.length} of 5 are up`,
      text: up.length === MAJORITY
        ? 'This is the minimum. Kill one more and writes stop.'
        : `Writes go on, because ${MAJORITY} servers are enough to agree. Kill another one.`,
    };
  }
  return {
    key: `well ${state.leader}`,
    tone: 'working',
    title: `Server ${state.leader} is the leader`,
    text: `It passes every change on to the others. A change is confirmed once ${MAJORITY} of the 5 servers have saved it.`,
  };
}

let headlineKey = '';

export function showHeadline({ key, tone, title, text }) {
  if (key === headlineKey) return;
  headlineKey = key;
  setAttr($('headline'), 'data-tone', tone);
  setText($('headline-title'), title);
  setText($('headline-text'), text);
  announce(`${title}. ${text}`);
}

// ---- The checker ------------------------------------------------------------

const VERDICTS = {
  consistent: 'Consistent so far:',
  checking: 'Checking',
  violation: 'Violation found:',
};

export function showVerdict(verdict, onPurpose) {
  const box = $('verdict');
  const changed = box.dataset.status !== verdict.status;
  setAttr(box, 'data-status', verdict.status);
  setText($('verdict-title'), VERDICTS[verdict.status] || VERDICTS.checking);
  const unknown = verdict.unknown ? `, ${verdict.unknown.toLocaleString('en')} with unknown outcome` : '';
  setText($('verdict-count'), `${plural(verdict.ops, 'operation')} checked${unknown}`);
  setText($('verdict-text'), verdict.status === 'violation'
    ? `${verdict.detail || 'An answer does not fit any possible order of the requests.'} ${onPurpose ? 'This is the bug that was put in on purpose.' : 'This is a bug: please copy the link to this run and report it.'}`
    : 'A checker tests every answer against what one correct database could have said.');
  if (changed && verdict.status !== 'checking') announce(VERDICTS[verdict.status].replace(':', ''), 'verdict-announcer');
}

// ---- Requests ---------------------------------------------------------------

const REQUESTS = {
  put: (op) => `Write ${op.key} = ${op.value}`,
  get: (op) => `Read ${op.key}`,
  delete: (op) => `Delete ${op.key}`,
  cas: (op) => `Change ${op.key} to ${op.value}`,
};

function outcome(op) {
  if (op.status === 'pending') return 'waiting';
  if (op.status === 'unknown') return 'outcome unknown';
  if (op.status === 'refused') return 'refused';
  if (op.kind === 'get') return op.result === '' || op.result === undefined ? 'nothing stored' : `returned ${op.result}`;
  if (op.kind === 'cas' && op.result) return op.result;
  return 'confirmed';
}

const requestRows = new Map();

export function showRequests(ops) {
  const list = $('requests');
  for (const op of ops) {
    let row = requestRows.get(op.n);
    if (!row) {
      row = { item: make('li', 'request'), what: make('span', 'request-what'), by: make('span', 'request-by'), result: make('span', 'request-result') };
      row.item.append(row.what, row.by, row.result);
      requestRows.set(op.n, row);
      list.prepend(row.item);
      setText(row.what, (REQUESTS[op.kind] || REQUESTS.get)(op));
      setText(row.by, op.by === 'you' ? 'sent by you' : '');
      setAttr(row.item, 'data-by', op.by);
    }
    setAttr(row.item, 'data-status', op.status);
    setText(row.result, outcome(op));
  }
  const shown = new Set(ops.map((op) => op.n));
  for (const [n, row] of requestRows) {
    if (!shown.has(n)) {
      row.item.remove();
      requestRows.delete(n);
    }
  }
  $('requests-empty').hidden = ops.length > 0;
}

// ---- Events -----------------------------------------------------------------

let lastEvent = 0;

export function showEvents(events) {
  const list = $('events');
  for (const event of events) {
    if (event.n <= lastEvent) continue;
    lastEvent = event.n;
    const item = make('li', 'event');
    item.dataset.kind = event.kind;
    item.append(make('span', 'event-time', clock(event.time)), make('span', 'event-text', event.text));
    list.prepend(item);
    if (list.children.length > FEED_LENGTH) list.lastElementChild.remove();
  }
  $('events-empty').hidden = lastEvent > 0;
}

// ---- Stored data ------------------------------------------------------------

let dataShown = '';

export function showData(data) {
  const signature = JSON.stringify(data);
  if (signature === dataShown) return;
  dataShown = signature;
  $('data').replaceChildren(...data.map(({ key, value }) => {
    const row = make('div', 'pair');
    row.append(make('dt', 'pair-key', key), make('dd', 'pair-value', value));
    return row;
  }));
  $('data-empty').hidden = data.length > 0;
}

// Clears the lists when a different cluster is loaded.
export function resetPanels() {
  lastEvent = 0;
  dataShown = '';
  headlineKey = '';
  requestRows.clear();
  $('events').replaceChildren();
  $('requests').replaceChildren();
}
