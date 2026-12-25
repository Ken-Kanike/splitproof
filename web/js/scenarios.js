// The guided runs. A run is a list of beats, and each beat can have:
//
//   say     the caption, as text or as a function of the current state
//   act     what to do when the beat starts, as a list of engine actions
//   until   a condition on the state that has to come true
//   hold    how long to stay on the caption after that, in simulated time
//
// Nothing here looks at the wall clock. Waiting for conditions and for
// simulated time means that a run still makes sense at 0.25x, at 4x, paused or
// stepped through one event at a time.
//
// `memo` carries facts from one beat to the next, such as who was killed.

import { SERVERS } from './geometry.js';

const GIVE_UP_AFTER = 40000;

const node = (state, id) => state.nodes[id - 1];
const newest = (state) => Math.max(...state.nodes.map((n) => n.commit));
const allInStep = (state) => state.leader > 0
  && state.nodes.every((n) => n.up && n.term === node(state, state.leader).term && newest(state) - n.commit <= 2);
const followers = (state) => SERVERS.filter((id) => id !== state.leader);
const asking = (state) => state.nodes.find((n) => n.up && (n.role === 'candidate' || n.role === 'precandidate'));

// Every run starts from a healthy cluster with its normal settings.
const GET_READY = {
  say: 'First, all five servers get back in step.',
  act: () => [
    { type: 'calm' },
    { type: 'loss', percent: 0 },
    { type: 'delay', ms: 300 },
    { type: 'traffic', on: true },
  ],
  until: allInStep,
  hold: 600,
};

export const SCENARIOS = {
  leader: {
    name: 'Kill the leader',
    beats: [
      GET_READY,
      {
        say: ({ leader }) => `Server ${leader} is the leader. Every change goes through it. It is about to die.`,
        hold: 3500,
      },
      {
        act: (state, memo) => {
          memo.old = state.leader;
          memo.confirmed = state.confirmed;
          return [{ type: 'crash', node: memo.old }];
        },
        say: (state, { old }) => `Server ${old} is dead. Nobody told the others. They only notice that it has gone quiet.`,
        until: (state, memo) => {
          memo.asker = asking(state)?.id;
          return memo.asker > 0;
        },
        hold: 700,
      },
      {
        say: (state, { asker }) => `Server ${asker} has waited long enough. It asks the others for their votes and needs three, counting its own.`,
        until: (state, { old }) => state.leader > 0 && state.leader !== old,
        hold: 1500,
      },
      {
        say: ({ leader }) => `Server ${leader} won the vote and leads now. Every confirmed write is still there, and new ones go through.`,
        until: (state, memo) => state.confirmed > memo.confirmed,
        hold: 4500,
      },
      {
        act: (state, { old }) => [{ type: 'restart', node: old }],
        say: (state, { old }) => `Server ${old} is back. It sees that there is a new leader, follows it and copies what it missed.`,
        until: allInStep,
        hold: 4000,
      },
    ],
  },

  split: {
    name: 'Split the network 3 to 2',
    beats: [
      GET_READY,
      {
        say: ({ leader }) => `Server ${leader} leads all five servers. Now the network between them gets cut.`,
        hold: 3000,
      },
      {
        act: (state, memo) => {
          memo.old = state.leader;
          memo.neighbour = (state.leader % SERVERS.length) + 1;
          return [{ type: 'partition', side: [memo.old, memo.neighbour].sort() }];
        },
        say: (state, { old, neighbour }) => `Servers ${old} and ${neighbour} are cut off from the other three. All five are still running.`,
        until: (state, { old }) => state.leader > 0 && state.leader !== old,
        hold: 800,
      },
      {
        act: (state, memo) => {
          memo.confirmed = state.confirmed;
          return [];
        },
        say: ({ leader }) => `The three can still agree, so they elected server ${leader} and keep confirming writes.`,
        until: (state, memo) => state.confirmed >= memo.confirmed + 2,
        hold: 2500,
      },
      {
        say: (state, { old, neighbour }) => (node(state, old).last > node(state, old).commit
          ? `Server ${old} has entries that only two servers know about. They stay hollow: two is not enough to confirm anything.`
          : `Servers ${old} and ${neighbour} confirm nothing on their own. That keeps the data from going two ways.`),
        hold: 6000,
      },
      {
        act: () => [{ type: 'heal' }],
        say: 'The network is whole again. The two servers drop whatever was never confirmed and copy the list that was.',
        until: allInStep,
        hold: 4000,
      },
    ],
  },

  majority: {
    name: 'Lose the majority',
    beats: [
      GET_READY,
      {
        act: (state, memo) => {
          [memo.first, memo.second] = followers(state);
          memo.confirmed = state.confirmed;
          return [{ type: 'crash', node: memo.first }];
        },
        say: (state, { first }) => `Server ${first} is dead. Four are left, and writes go on.`,
        until: (state, memo) => state.confirmed > memo.confirmed,
        hold: 3000,
      },
      {
        act: (state, memo) => {
          memo.confirmed = state.confirmed;
          return [{ type: 'crash', node: memo.second }];
        },
        say: (state, { second }) => `Server ${second} is dead too. Three are left. That is the least that works, but it works.`,
        until: (state, memo) => state.leader > 0 && state.confirmed > memo.confirmed,
        hold: 3000,
      },
      {
        act: (state, memo) => {
          memo.third = state.leader;
          return [{ type: 'crash', node: memo.third }];
        },
        say: 'A third one dies. Two servers cannot be sure that they speak for all five, so they refuse writes. Refusing is safer than losing data.',
        until: (state) => !state.available,
        hold: 8000,
      },
      {
        act: (state, memo) => {
          memo.confirmed = state.confirmed;
          return [{ type: 'restart', node: memo.first }];
        },
        say: (state, { first }) => `Server ${first} restarts. That makes three again, so they choose a leader and carry on where they stopped.`,
        until: (state, memo) => state.leader > 0 && state.confirmed > memo.confirmed,
        hold: 3500,
      },
      {
        act: (state, memo) => [{ type: 'restart', node: memo.second }, { type: 'restart', node: memo.third }],
        say: 'The other two return and catch up. Nothing that was confirmed has gone missing.',
        until: allInStep,
        hold: 4000,
      },
    ],
  },

  catchup: {
    name: 'A crashed server catches up',
    beats: [
      GET_READY,
      {
        act: (state, memo) => {
          memo.asleep = followers(state)[1];
          memo.from = node(state, memo.asleep).commit;
          return [{ type: 'crash', node: memo.asleep }];
        },
        say: (state, { asleep }) => `Server ${asleep} is dead. The other four go on without it.`,
        until: (state, { from }) => newest(state) >= from + 6,
        hold: 500,
      },
      {
        say: (state, { asleep, from }) => `Look at its row in the list of copies: server ${asleep} has missed ${newest(state) - from} entries.`,
        hold: 4000,
      },
      {
        act: (state, memo) => {
          memo.target = newest(state);
          return [{ type: 'restart', node: memo.asleep }];
        },
        say: (state, { asleep }) => `Server ${asleep} is back with what it had saved. The leader finds the point where the two lists stop matching and sends the rest.`,
        until: (state, { asleep, target }) => node(state, asleep).commit >= target,
        hold: 2500,
      },
      {
        say: (state, { asleep }) => `Server ${asleep} has the full list again. No one had to copy a file or press a button.`,
        until: allInStep,
        hold: 4000,
      },
    ],
  },
};

export class ScenarioRunner {
  // perform sends one action to the engine. onChange is called with the
  // current caption whenever it changes, and with null when the run is over.
  constructor({ perform, onChange }) {
    this.perform = perform;
    this.onChange = onChange;
    this.current = null;
  }

  get running() {
    return this.current !== null;
  }

  start(id, state) {
    this.current = { id, scenario: SCENARIOS[id], beat: 0, memo: {} };
    this.enter(state);
  }

  stop(reason = 'stopped') {
    if (!this.running) return;
    this.current = null;
    this.onChange(null, reason);
  }

  enter(state) {
    const run = this.current;
    const beat = run.scenario.beats[run.beat];
    run.since = state.time;
    run.metAt = null;
    for (const action of beat.act ? beat.act(state, run.memo) : []) this.perform(action);
    const text = typeof beat.say === 'function' ? beat.say(state, run.memo) : beat.say;
    this.onChange({ id: run.id, name: run.scenario.name, text, step: run.beat + 1, steps: run.scenario.beats.length });
  }

  // Called with every new state.
  tick(state) {
    const run = this.current;
    if (!run) return;
    const beat = run.scenario.beats[run.beat];
    if (run.metAt === null) {
      if (!beat.until || beat.until(state, run.memo)) {
        run.metAt = state.time;
      } else if (state.time - run.since > GIVE_UP_AFTER) {
        // The cluster is random, so a run may take an unlucky turn. It is
        // better to say so than to keep a caption that is not true.
        this.stop('stuck');
        return;
      }
    }
    if (run.metAt === null || state.time - run.metAt < beat.hold) return;
    run.beat += 1;
    if (run.beat === run.scenario.beats.length) this.stop('finished');
    else this.enter(state);
  }
}
