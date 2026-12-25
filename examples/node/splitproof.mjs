// A small client for Splitproof, for Node 18 and later. It has no dependencies,
// so you can copy this one file into your project.
//
//   import { Client } from './splitproof.mjs';
//
//   const db = new Client(['http://127.0.0.1:8001', 'http://127.0.0.1:8002', 'http://127.0.0.1:8003']);
//   await db.put('city', 'Mumbai');
//   await db.get('city');                     // 'Mumbai', or null if there is no such key
//   await db.cas('city', 'Mumbai', 'Pune');   // { swapped: true }, or { swapped: false, current }
//   await db.cas('new-key', null, 'first');   // only if the key does not exist yet
//   await db.delete('city');
//
// A write ends in one of three ways. Its promise resolves, and then a majority
// of the servers has it on disk. It rejects with Refused, and then nothing
// happened. Or it rejects with Unknown, and then the write may have happened:
// read before you go on.

export class Refused extends Error {}
export class Unknown extends Error {}
class SessionExpired extends Error {}

const sleep = (ms) => new Promise((resolve) => { setTimeout(resolve, ms); });
const path = (kind, key) => `/v1/${kind}/${encodeURIComponent(key)}`;

export class Client {
  #servers;
  #next = 0;
  #target;
  #timeout;
  #attempt;
  #session = null;
  #seq = 0;
  #queue = Promise.resolve();

  // timeout is how long to try one operation, attempt how long to wait for one
  // answer before asking another server. Both are in milliseconds.
  constructor(servers, { timeout = 10_000, attempt = 2_000 } = {}) {
    if (!servers.length) throw new TypeError('give the URL of at least one server');
    this.#servers = servers.map((s) => s.replace(/\/+$/, ''));
    this.#timeout = timeout;
    this.#attempt = attempt;
    this.#tryAnother();
  }

  // Returns the newest confirmed value, or null if the key does not exist.
  get(key) {
    return this.#inTurn(async (deadline) => {
      const answer = await this.#ask('GET', path('kv', key), undefined, null, deadline);
      return answer.error ? null : answer.value;
    });
  }

  async put(key, value) { await this.#write('PUT', path('kv', key), { value }); }

  async delete(key) { await this.#write('DELETE', path('kv', key)); }

  // Sets a key only if it holds what is expected. null means: must not exist.
  cas(key, expect, value) { return this.#write('POST', path('cas', key), { expect, value }); }

  // The writes of a session have an order, so operations wait for each other.
  #inTurn(operation) {
    const result = this.#queue.then(() => operation(Date.now() + this.#timeout));
    this.#queue = result.catch(() => {});
    return result;
  }

  // Writes go out in a session, with a number. That makes it safe to send one
  // again: the servers carry it out once and repeat their answer.
  #write(method, where, body) {
    return this.#inTurn(async (deadline) => {
      for (;;) {
        if (this.#session === null) {
          const { session } = await this.#ask('POST', '/v1/session', undefined, null, deadline);
          this.#session = session;
          this.#seq = 0;
        }
        this.#seq += 1;
        const headers = { 'Splitproof-Session': `${this.#session}`, 'Splitproof-Seq': `${this.#seq}` };
        try {
          return await this.#ask(method, where, body, headers, deadline);
        } catch (error) {
          if (!(error instanceof SessionExpired)) throw error;
          // Nothing was sent before, so start over with a new session.
        }
      }
    });
  }

  // Asks one server after the other until there is a definite answer.
  async #ask(method, where, body, headers, deadline) {
    let sent = false; // whether an earlier attempt may have reached the leader
    let problem = 'no server was asked';
    while (Date.now() < deadline) {
      let status;
      let answer;
      try {
        const response = await fetch(this.#target + where, {
          method,
          headers: headers ?? {},
          body: body && JSON.stringify(body),
          signal: AbortSignal.timeout(Math.max(50, Math.min(this.#attempt, deadline - Date.now()))),
        });
        status = response.status;
        answer = await response.json();
      } catch (error) {
        sent = true;
        problem = `${this.#target}: ${error.cause?.message ?? error.message}`;
        this.#tryAnother();
        await sleep(50);
        continue;
      }
      if (!answer.error || answer.error === 'not_found') return answer;
      problem = `${answer.error}: ${answer.message}`;
      if (answer.error === 'not_leader') {
        if (answer.leader?.url) this.#target = answer.leader.url;
        else this.#tryAnother();
        continue;
      }
      if (answer.error === 'session_expired') {
        this.#session = null;
        throw sent ? new Unknown(problem) : new SessionExpired();
      }
      if (answer.error === 'superseded') throw new Unknown(problem);
      if (status < 500) throw new Refused(problem);
      // There is an election, or the answer took too long.
      sent ||= answer.applied === 'unknown';
      if (status !== 504) this.#tryAnother();
      await sleep(50);
    }
    const Problem = headers && sent ? Unknown : Refused;
    throw new Problem(`time ran out; last problem: ${problem}`);
  }

  #tryAnother() {
    this.#target = this.#servers[this.#next % this.#servers.length];
    this.#next += 1;
  }
}
