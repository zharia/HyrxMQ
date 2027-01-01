#!/usr/bin/env node
"use strict";

const amqp = require("amqplib");
const host = process.env.HYRX_HOST || "127.0.0.1";
const port = Number(process.env.HYRX_PORT || "5702");
const user = process.env.HYRX_USER || "admin";
const pass = process.env.HYRX_PASS || "";
const queue = "hyrx.node.inflight." + process.pid;
const body = Buffer.from("node-inflight-unacked-redelivery");

function delay(ms) { return new Promise(resolve => setTimeout(resolve, ms)); }
function timeout(promise, ms, label) {
  return Promise.race([
    promise,
    new Promise((_, reject) => setTimeout(() => reject(new Error(label + " timed out")), ms)),
  ]);
}
async function connect() {
  // Heartbeat liveness is tested by the normal four-client suite. Disable it
  // for this deliberate raw-socket abort so the client's timer cannot race
  // the expected loss of the first transport.
  return amqp.connect(
    `amqp://${encodeURIComponent(user)}:${encodeURIComponent(pass)}@${host}:${port}/?heartbeat=0`
  );
}

(async () => {
  let first;
  let second;
  try {
    first = await connect();
    first.on("error", () => { /* expected after raw socket destruction */ });
    first.connection.on("error", () => { /* expected transport abort */ });
    const ch1 = await first.createChannel();
    ch1.on("error", () => { /* expected after raw socket destruction */ });
    await ch1.assertQueue(queue, { durable: false, exclusive: false, autoDelete: false });
    let receivedResolve;
    const received = new Promise(resolve => { receivedResolve = resolve; });
    await ch1.consume(queue, msg => {
      if (msg) receivedResolve(msg); // deliberately leave the delivery unacked
    }, { noAck: false });
    ch1.sendToQueue(queue, body);
    const original = await timeout(received, 10000, "first unacked delivery");
    if (!original.content.equals(body)) throw new Error("first delivery body mismatch");

    // Destroy the underlying socket; do not send connection.close.
    const raw = first.connection && first.connection.stream;
    if (!raw || raw.destroyed) throw new Error("AMQP TCP socket missing before abort");
    raw.destroy();
    await delay(250);

    second = await connect();
    const ch2 = await second.createChannel();
    let recovered = null;
    const deadline = Date.now() + 10000;
    while (!recovered && Date.now() < deadline) {
      recovered = await ch2.get(queue, { noAck: false });
      if (!recovered) await delay(100);
    }
    if (!recovered) throw new Error("unacked delivery was not requeued");
    if (!recovered.content.equals(body)) throw new Error("redelivered body mismatch");
    if (recovered.fields.redelivered !== true) throw new Error("redelivered flag not set");
    ch2.ack(recovered);
    await ch2.deleteQueue(queue);
    await ch2.close();
    await second.close();
    second = null;
    console.log("NODE_INFLIGHT_DISCONNECT=PASS");
    console.log("unacked_delivery_requeued=PASS");
    console.log("redelivered_flag=PASS");
  } catch (error) {
    console.error("NODE_INFLIGHT_DISCONNECT=FAIL", error && error.stack ? error.stack : error);
    process.exitCode = 1;
  } finally {
    if (first) {
      try { await first.close(); } catch (_) { /* socket may already be destroyed */ }
    }
    if (second) {
      try { await second.close(); } catch (_) { /* best effort */ }
    }
  }
})();
