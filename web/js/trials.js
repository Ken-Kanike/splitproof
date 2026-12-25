// Trials: a cluster with a known mistake in its code, or the correct code with
// the same trouble. The engine does the work; this file holds the words.

export const TRIALS = {
  'read-without-proof': {
    name: 'Trust an old leader',
    running: 'The leader keeps being frozen and cut off, until it answers with old data after it wakes up.',
    caught: 'The leader froze and the others chose a new one. When it woke up, it still believed that it was the leader and answered with old data.',
    fixed: 'Correct code asks a majority before it answers a read, so an old leader finds out that it has been replaced.',
  },
  'answer-before-sync': {
    name: 'Say “saved” too early',
    running: 'The power keeps failing everywhere at once, right after a write was confirmed.',
    caught: 'The power failed right after a write was confirmed. It was not on the disks yet, so it is gone, although a majority had promised to keep it.',
    fixed: 'Correct code waits for the disk before it confirms anything. This is why the servers answer more slowly here.',
  },
  'ignore-sessions': {
    name: 'Forget who asked',
    running: 'The leader keeps dying after it made a change and before it could say so. The client then asks again.',
    caught: 'A leader died before it could confirm a change. The client asked again, the next leader did not recognise the request, and it was carried out a second time.',
    fixed: 'Correct code remembers the last request of every client, so a repeated one gets the first answer again.',
  },
};

// Describes the trial in a state of the engine, or returns null if there is none.
export function describeTrial({ bug, fixed, verdict }) {
  const trial = TRIALS[bug];
  if (!trial) return null;
  if (fixed) {
    return verdict.status === 'violation'
      ? { title: 'Correct code, and still a violation.', text: 'This should never happen. Please copy the link to this run and report it.', other: 'Same trouble, broken code' }
      : { title: 'Same trouble, correct code.', text: trial.fixed, other: 'Same trouble, broken code' };
  }
  return verdict.status === 'violation'
    ? { title: 'Caught.', text: trial.caught, other: 'Same trouble, correct code' }
    : { title: `Broken on purpose: ${trial.name.toLowerCase()}.`, text: trial.running, other: 'Same trouble, correct code' };
}
