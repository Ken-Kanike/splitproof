// The only file that knows how the simulation is loaded. Everything else talks
// to the object returned by loadEngine(), whose methods take and return plain
// JavaScript values.
//
// The engine is the database's own Go code compiled to WebAssembly. It
// exchanges JSON strings with the page, and this file does the converting.

const WASM_URL = new URL('../splitproof.wasm', import.meta.url);
const GO_SUPPORT_URL = new URL('../wasm_exec.js', import.meta.url);
const START_TIMEOUT_MS = 20000;

// While working on the page, "?engine=mock" on a local server swaps in a small
// JavaScript imitation. It lives outside this folder and is never published.
const useMock = ['localhost', '127.0.0.1'].includes(location.hostname)
  && new URLSearchParams(location.search).get('engine') === 'mock';

// onProgress receives (fraction, bytes). The fraction is null when the server
// does not say how large the download is.
export async function loadEngine(onProgress, { retry = false } = {}) {
  const raw = useMock
    ? await (await import('../../mock/engine.js')).loadMock(onProgress)
    : await loadWasm(onProgress, retry);

  return {
    create: (seed, trial = {}) => check(raw.create(JSON.stringify({ seed, ...trial }))),
    load: (replay) => JSON.parse(raw.load(replay)),
    advance: (ms) => raw.advance(ms),
    step: () => JSON.parse(raw.step()),
    act: (action) => JSON.parse(raw.act(JSON.stringify(action))),
    share: () => JSON.parse(raw.share()),
    state: () => JSON.parse(raw.state()),
  };
}

function check(text) {
  const result = JSON.parse(text);
  if (result.error) throw new Error(result.error);
  return result;
}

async function loadWasm(onProgress, retry) {
  const [response] = await Promise.all([
    // After a failure, go past the browser cache in case it holds a bad copy.
    fetch(WASM_URL, { cache: retry ? 'reload' : 'default' }),
    loadScript(GO_SUPPORT_URL),
  ]);
  if (!response.ok) throw new Error(`The server answered ${response.status} for the simulation file`);

  const go = new globalThis.Go();
  const { instance } = await instantiate(response, go.importObject, onProgress);

  await new Promise((resolve, reject) => {
    globalThis.addEventListener('splitproof-ready', resolve, { once: true });
    setTimeout(() => reject(new Error('The simulation did not start in time')), START_TIMEOUT_MS);
    // run() only settles when the Go program ends, which it should never do.
    go.run(instance).then(() => reject(new Error('The simulation stopped while starting')), reject);
  });
  return globalThis.splitproof;
}

// Compiles the module while it is still downloading and counts the bytes on
// the way. Wrapping the stream in a new Response also sets the content type
// that browsers insist on, so a server that sends the wrong one still works.
function instantiate(response, imports, onProgress) {
  // For a compressed transfer, Content-Length counts compressed bytes while
  // the stream delivers unpacked ones, so the two cannot be compared.
  const compressed = response.headers.get('Content-Encoding');
  const total = compressed ? 0 : Number(response.headers.get('Content-Length')) || 0;
  let received = 0;
  const counter = new TransformStream({
    transform(chunk, controller) {
      received += chunk.byteLength;
      onProgress(total ? Math.min(1, received / total) : null, received);
      controller.enqueue(chunk);
    },
  });
  const counted = new Response(response.body.pipeThrough(counter), {
    headers: { 'Content-Type': 'application/wasm' },
  });
  if (WebAssembly.instantiateStreaming) return WebAssembly.instantiateStreaming(counted, imports);
  return counted.arrayBuffer().then((bytes) => WebAssembly.instantiate(bytes, imports));
}

function loadScript(url) {
  if (globalThis.Go) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const script = document.createElement('script');
    script.src = url;
    script.onload = resolve;
    script.onerror = () => { script.remove(); reject(new Error('The support file for the simulation did not load')); };
    document.head.append(script);
  });
}
