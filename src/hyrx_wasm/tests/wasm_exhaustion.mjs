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

// Consume the remaining bounded heap in minimum-sized non-zero allocations.
// Once those fail, zero-size allocation must fail identically rather than
// bypassing exhaustion merely because its requested payload length is zero.
const tailAllocations = [];
for (let i = 0; i < 100000; i++) {
  const ptr = exports.hyrx_alloc(8);
  if (ptr === 0) break;
  tailAllocations.push(ptr);
}
assert.ok(tailAllocations.length > 0, 'tail allocations did not consume remaining memory');
assert.equal(exports.hyrx_alloc(0), 0,
  'zero-size allocation bypassed an exhausted bounded heap');
assert.equal(engine.getLastError().name, 'ALLOCATION_FAILED');

// Releasing a real block must make zero-size allocation recoverable again.
exports.hyrx_free(allocations[0]);
const zeroAfterRecovery = exports.hyrx_alloc(0);
assert.ok(zeroAfterRecovery > 0, 'zero-size allocation did not recover after memory release');
exports.hyrx_free(zeroAfterRecovery);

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
for (const ptr of tailAllocations) exports.hyrx_free(ptr);

// The engine remains callable after exhaustion and recovery.
assert.equal(engine.declareQueue('after-exhaustion'), 1);
assert.equal(engine.getQueueDepth('after-exhaustion'), 0);
engine.shutdown();
console.log(`HYRXWASM_EXHAUSTION=PASS allocations=${allocations.length} tail_allocations=${tailAllocations.length} zero_size_exhaustion=PASS reused=${reused} memory_bytes=${exports.memory.buffer.byteLength}`);
