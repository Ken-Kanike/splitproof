// Tests against a real cluster. scripts/test-examples.sh starts one and runs them.

import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { Client, Refused } from './splitproof.mjs';
import { Flags } from './flags.mjs';

const SERVERS = process.env.SPLITPROOF.split(',');
const cluster = (...command) => execFileSync(fileURLToPath(new URL('../../scripts/cluster.sh', import.meta.url)), command, { encoding: 'utf8' });

test('all operations', async () => {
  const db = new Client(SERVERS);
  for (const key of ['plain', 'with/slash', '100% & ünïcode ?', 'a b']) {
    await db.delete(key);
    await db.put(key, 'one');
    assert.equal(await db.get(key), 'one');
    assert.equal((await db.cas(key, 'one', 'two')).swapped, true);
    assert.deepEqual(await db.cas(key, 'one', 'three'), { swapped: false, current: 'two' });
    await db.delete(key);
    assert.equal(await db.get(key), null);
    assert.equal((await db.cas(key, null, 'new')).swapped, true);
  }
});

test('refused', async () => {
  await assert.rejects(new Client(SERVERS).put('k'.repeat(2000), 'the key is too long'), Refused);
  await assert.rejects(new Client(['http://127.0.0.1:1'], { timeout: 300 }).get('nobody is there'), Refused);
});

test('counting while the leader dies', async () => {
  const db = new Client(SERVERS, { timeout: 30_000 });
  await db.put('counter', '0');
  let dead;
  for (let n = 0; n < 200; n++) {
    if (n === 100) [, dead] = cluster('kill-leader').split(' ');
    // A write that ran twice would make a later swap fail.
    assert.equal((await db.cas('counter', `${n}`, `${n + 1}`)).swapped, true);
  }
  cluster('restart', dead);
  assert.equal(await db.get('counter'), '200');
});

test('every copy of a service sees a changed flag', async () => {
  const [here, there] = [new Flags(new Client(SERVERS), 'test'), new Flags(new Client(SERVERS), 'test')];
  await there.start(50);
  assert.equal(there.on('dark'), false);
  // Two people change different flags at the same time, and none gets lost.
  await Promise.all([here.set('dark', true), there.set('fast', true)]);
  await new Promise((resolve) => { setTimeout(resolve, 500); });
  assert.equal(there.on('dark') && there.on('fast'), true);
  there.stop();
});
