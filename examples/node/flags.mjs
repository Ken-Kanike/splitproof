// Feature flags for a web service. All copies of the service share them, and a
// change reaches every copy within a second, without a new release.
//
// Every request asks the copy in memory, so flags cost no time and keep working
// with the last known values while the cluster cannot be reached.
//
//   scripts/cluster.sh start
//   node examples/node/flags.mjs                      # a web service on port 3000
//   bin/splitctl put flags/checkout '{"new-button":true}'
//   curl localhost:3000

import { createServer } from 'node:http';
import { fileURLToPath } from 'node:url';
import { Client } from './splitproof.mjs';

export class Flags {
  #values = {};
  #timer;
  #db;
  #key;

  constructor(db, group) {
    this.#db = db;
    this.#key = `flags/${group}`;
  }

  // Splitproof cannot call back when a key changes, so this asks regularly.
  async start(everyMs = 1000) {
    await this.refresh();
    this.#timer = setInterval(() => this.refresh().catch((error) => {
      console.error(`flags: keeping the old values: ${error.message}`);
    }), everyMs);
  }

  stop() { clearInterval(this.#timer); }

  async refresh() { this.#values = JSON.parse(await this.#db.get(this.#key) ?? '{}'); }

  on(name) { return this.#values[name] === true; }

  // Changes one flag. Two people may do so at the same time, so this repeats
  // until nobody else has changed the group in between.
  async set(name, value) {
    let text = await this.#db.get(this.#key);
    for (;;) {
      const { swapped, current } = await this.#db.cas(this.#key, text, JSON.stringify({ ...JSON.parse(text ?? '{}'), [name]: value }));
      if (swapped) break;
      text = current ?? null;
    }
    await this.refresh();
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const servers = process.env.SPLITPROOF ?? 'http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003';
  const flags = new Flags(new Client(servers.split(',')), 'checkout');
  await flags.start();
  createServer((request, response) => {
    response.end(flags.on('new-button') ? 'the new button\n' : 'the old button\n');
  }).listen(3000, () => console.log('http://localhost:3000'));
}
