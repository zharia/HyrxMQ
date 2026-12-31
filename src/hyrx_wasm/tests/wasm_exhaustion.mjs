import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { HyrxEngine } from '../js/hyrx.js';

// This artifact is deliberately linked with a 16 MiB maximum linear memory.
// It tests actual memory.grow failure without risking an unbounded host allocation.
const wasmBytes = await readFile(new URL('../dist/hyrx-limited.wasm', import.meta.url));
globalThis.fetch = async () => new Response(wasmBytes, { status: 200 });

const engine = new HyrxEngine();
assert.equal(await engine.init(32, 'hyrx-wasm-limited-memory'), true);
const exports = engine._exports();
const allocations = [];
let exhausted = false;

for (let i = 0; i < 64; i++) {
  const ptr = exports.hyrx_alloc(1024 * 1024);
  if (ptr === 0) {
    exhausted = true;
    break;
  }
  allocations.push(ptr);
}
assert.equal(exhausted, true, 'bounded module did not report allocation exhaustion');
assert.ok(exports.memory.buffer.byteLength <= 16 * 1024 * 1024);

// Reclaim alternating blocks and ensure the allocator can still satisfy requests.
for (let i = 0; i < allocations.length; i += 2) exports.hyrx_free(allocations[i]);
let reused = 0;
for (let i = 0; i < Math.ceil(allocations.length / 2); i++) {
  const ptr = exports.hyrx_alloc(512 * 1024);
  if (ptr !== 0) {
    reused++;
    exports.hyrx_free(ptr);
  }
}
assert.ok(reused > 0, 'allocator did not recover after resource release');
for (let i = 1; i < allocations.length; i += 2) exports.hyrx_free(allocations[i]);

// The engine remains callable after exhaustion and recovery.
assert.equal(engine.declareQueue('after-exhaustion'), 1);
assert.equal(engine.getQueueDepth('after-exhaustion'), 0);
engine.shutdown();
console.log(`HYRXWASM_EXHAUSTION=PASS allocations=${allocations.length} reused=${reused} memory_bytes=${exports.memory.buffer.byteLength}`);
