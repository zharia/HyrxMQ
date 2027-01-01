#!/usr/bin/env node
'use strict';

/*
 * Node.js AMQP interop gate for HyrxMQ (M8.1).
 *
 * Drives the real `amqplib` client against build/hyrxmq-listen on a port that is
 * NOT RabbitMQ's 5672. Verifies: connect/handshake, exchange+queue declare, bind,
 * 10 publishes consumed back byte-for-byte, publisher confirms (confirm channel)
 * and basic.return for a mandatory unroutable publish.
 *
 * Port comes from HYRX_PORT (defaults 5672). Prints NODE_INTEROP=PASS or
 * NODE_INTEROP=FAIL with a per-step detail list; exits 0 only on full PASS.
 */

const amqp = require('amqplib');
const fs = require('fs');
const defs = require('amqplib/lib/defs');

const HOST = process.env.HYRX_HOST || '127.0.0.1';
const PORT = process.env.HYRX_PORT || '5672';
const USER = process.env.HYRX_USER || 'admin';
const PASS = process.env.HYRX_PASS || 'password';
const TLS_ENABLED = process.env.HYRX_TLS_ENABLED === 'true';
const URL = `${TLS_ENABLED ? 'amqps' : 'amqp'}://${encodeURIComponent(USER)}:${encodeURIComponent(PASS)}@${HOST}:${PORT}/?heartbeat=2`;
const TLS_OPTIONS = TLS_ENABLED ? {
  ca: fs.readFileSync(process.env.HYRX_TLS_CA),
  cert: fs.readFileSync(process.env.HYRX_TLS_CERT),
  key: fs.readFileSync(process.env.HYRX_TLS_KEY),
  servername: process.env.HYRX_TLS_SERVER_NAME || 'localhost',
  rejectUnauthorized: true,
} : undefined;

const EXCH = 'node-ex';
const QUEUE = 'node-q';
const GET_QUEUE = 'node-get-q';
const GET_BODY = 'node-basic-get-body';
const RK = 'node-key';
const N = 10;
const UNROUTABLE_RK = 'node-no-route';
const MSG_PREFIX = 'node-msg-';

const failures = [];
const notes = [];
let conn = null;

function note(msg) {
  notes.push(msg);
}

function fail(msg) {
  failures.push(msg);
}

function withTimeout(promise, ms, label) {
  let timer;
  const guard = new Promise((_, rej) => {
    timer = setTimeout(() => rej(new Error(`${label}: timed out after ${ms}ms`)), ms);
  });
  return Promise.race([promise, guard]).finally(() => clearTimeout(timer));
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitFor(predicate, ms, label) {
  const deadline = Date.now() + ms;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await sleep(50);
  }
  throw new Error(`${label}: not satisfied within ${ms}ms`);
}

async function probeInFlightDisconnect() {
  const queue = `node-inflight-${process.pid}-${Date.now()}`;
  const body = Buffer.from('node-inflight-redelivery');
  // Heartbeat is qualified independently above. Disable it for the deliberate
  // socket-abort phase so the client's heartbeat watchdog does not race the
  // expected transport destruction.
  const disconnectURL = URL.replace("heartbeat=2", "heartbeat=0");
  const first = await withTimeout(amqp.connect(disconnectURL, TLS_OPTIONS), 10000, 'in-flight first connect');
  let firstCh = null;
  let intentionalDisconnect = false;
  const onTransportError = (error) => {
    if (!intentionalDisconnect) {
      fail(`unexpected in-flight probe connection error: ${error && error.message ? error.message : error}`);
    }
  };
  first.on('error', onTransportError);
  first.connection.on('error', onTransportError);
  try {
    firstCh = await withTimeout(first.createChannel(), 10000, 'in-flight first channel');
    firstCh.on('error', onTransportError);
    await withTimeout(firstCh.assertQueue(queue, {
      durable: false, exclusive: false, autoDelete: false,
    }), 10000, 'in-flight queue declare');

    let deliveredResolve;
    const delivered = new Promise((resolve) => { deliveredResolve = resolve; });
    await withTimeout(firstCh.consume(queue, (msg) => {
      if (msg !== null) deliveredResolve(msg);
    }, { noAck: false }), 10000, 'in-flight consume');
    firstCh.sendToQueue(queue, body);
    const unacked = await withTimeout(delivered, 10000, 'in-flight unacked delivery');
    if (unacked.content.toString('utf8') !== body.toString('utf8')) {
      throw new Error('first in-flight delivery body mismatch');
    }

    // Destroy the TCP/TLS stream without basic.ack or connection.close.
    intentionalDisconnect = true;
    first.connection.stream.destroy();
    await sleep(150);

    const second = await withTimeout(amqp.connect(disconnectURL, TLS_OPTIONS), 10000, 'in-flight recovery connect');
    try {
      const secondCh = await withTimeout(second.createChannel(), 10000, 'in-flight recovery channel');
      let recovered = false;
      const deadline = Date.now() + 10000;
      while (Date.now() < deadline && !recovered) {
        const result = await withTimeout(secondCh.get(queue, { noAck: false }), 3000, 'in-flight redelivery get');
        if (result !== false) {
          if (result.content.toString('utf8') !== body.toString('utf8')) {
            throw new Error('in-flight redelivery body mismatch');
          }
          if (!result.fields.redelivered) {
            throw new Error('in-flight redelivery did not set redelivered=true');
          }
          secondCh.ack(result);
          recovered = true;
        } else {
          await sleep(100);
        }
      }
      if (!recovered) throw new Error('unacknowledged delivery was not requeued after connection loss');
      await secondCh.deleteQueue(queue);
      await secondCh.close();
    } finally {
      await second.close();
    }
  } finally {
    try { if (firstCh && firstCh.close) await firstCh.close(); } catch (_) {}
    try { if (first.connection.stream && !first.connection.stream.destroyed) first.connection.stream.destroy(); } catch (_) {}
  }
  note('in-flight disconnect PASS (unacked delivery requeued with redelivered=true after abrupt socket loss)');
}

async function main() {
  try {
    conn = await withTimeout(amqp.connect(URL, TLS_OPTIONS), 10000, 'connect');
    note(`connected as ${USER}@${HOST}:${PORT} vhost=/`);

    const ch = await withTimeout(conn.createConfirmChannel(), 10000, 'createConfirmChannel');

    await withTimeout(ch.assertExchange(EXCH, 'direct', { durable: false, autoDelete: true }), 10000, 'exchange.declare');
    await withTimeout(ch.assertQueue(QUEUE, { durable: false, exclusive: true }), 10000, 'queue.declare');
    await withTimeout(ch.bindQueue(QUEUE, EXCH, RK), 10000, 'queue.bind');
    await withTimeout(ch.prefetch(10), 10000, 'basic.qos');
    note(`declared direct '${EXCH}', queue '${QUEUE}', bind '${RK}'; prefetch=10`);
    // Keep the connection idle for >2 negotiated heartbeat intervals. The
    // event loop services server heartbeats; the passive RPC proves liveness.
    await sleep(5500);
    const heartbeatQueue = await withTimeout(ch.checkQueue(QUEUE), 5000, 'heartbeat liveness');
    if (conn.connection.stream.destroyed || !heartbeatQueue) {
      fail('connection did not survive negotiated heartbeat interval');
    } else {
      note('heartbeat liveness PASS (2s negotiated; 5.5s idle; passive queue RPC succeeded)');
    }

    const received = [];
    await withTimeout(
      ch.consume(QUEUE, (msg) => {
        if (msg === null) return;
        received.push(msg.content.toString('utf8'));
        ch.ack(msg);
      }, { noAck: false }),
      10000, 'basic.consume'
    );

    for (let i = 1; i <= N; i++) {
      const body = Buffer.from(`${MSG_PREFIX}${i}`, 'utf8');
      await withTimeout(
        new Promise((res, rej) => {
          ch.publish(EXCH, RK, body, { persistent: false }, (err) => (err ? rej(err) : res()));
        }),
        10000, `basic.publish #${i}`
      );
    }
    note(`published ${N} messages on '${RK}'`);

    await withTimeout(ch.waitForConfirms(), 10000, 'publisher confirms');
    note('publisher confirms OK (broker acked all 10)');

    await waitFor(() => received.length >= N, 10000, 'deliveries');
    for (let i = 1; i <= N; i++) {
      const expected = `${MSG_PREFIX}${i}`;
      if (received[i - 1] !== expected) {
        fail(`body mismatch at index ${i - 1}: expected ${JSON.stringify(expected)}, got ${JSON.stringify(received[i - 1])}`);
      }
    }
    if (received.length !== N) fail(`expected ${N} deliveries, got ${received.length}`);
    if (failures.length === 0) note(`consumed ${received.length} messages, bodies verified`);

    // ---- basic.get and get-empty on a queue without a consumer ----
    await withTimeout(ch.assertQueue(GET_QUEUE, { durable: false, exclusive: true }), 10000, 'get queue.declare');
    await withTimeout(
      new Promise((res, rej) => {
        ch.sendToQueue(GET_QUEUE, Buffer.from(GET_BODY, 'utf8'), { persistent: false },
          (err) => (err ? rej(err) : res()));
      }),
      10000, 'get queue publish'
    );
    await withTimeout(ch.waitForConfirms(), 10000, 'get queue publisher confirm');
    const got = await withTimeout(ch.get(GET_QUEUE, { noAck: false }), 10000, 'basic.get');
    if (got === false) {
      fail('basic.get returned empty after publish');
    } else {
      const body = got.content.toString('utf8');
      if (body !== GET_BODY) fail(`basic.get body mismatch: expected ${JSON.stringify(GET_BODY)}, got ${JSON.stringify(body)}`);
      ch.ack(got);
      const empty = await withTimeout(ch.get(GET_QUEUE, { noAck: false }), 10000, 'basic.get empty');
      if (empty !== false) fail('basic.get did not return empty after ack');
      else note('basic.get body verified, acked, then get-empty verified');
    }

    // ---- basic.qos prefetch enforcement with outstanding deliveries ----
    const QOS_QUEUE = 'node-qos-enforcement-q';
    const QOS_BODIES = ['node-qos-1', 'node-qos-2', 'node-qos-3'];
    await withTimeout(ch.prefetch(1), 10000, 'basic.qos prefetch=1');
    await withTimeout(ch.assertQueue(QOS_QUEUE, { durable: false, exclusive: true }), 10000, 'qos queue.declare');
    for (const body of QOS_BODIES) {
      await withTimeout(new Promise((res, rej) => ch.sendToQueue(QOS_QUEUE, Buffer.from(body), {}, (err) => err ? rej(err) : res())), 10000, 'qos publish');
    }
    await withTimeout(ch.waitForConfirms(), 10000, 'qos publisher confirms');
    const qosReceived = [];
    const qosConsumer = await withTimeout(ch.consume(QOS_QUEUE, (msg) => {
      if (msg !== null) qosReceived.push(msg);
    }, { noAck: false }), 10000, 'qos basic.consume');
    await withTimeout(waitFor(() => qosReceived.length >= 1, 5000, 'first prefetch delivery'), 6000, 'first prefetch delivery');
    await sleep(500);
    if (qosReceived.length !== 1) fail(`prefetch=1 allowed ${qosReceived.length} unacked deliveries before ack`);
    if (qosReceived[0]) ch.ack(qosReceived[0]);
    for (let i = 1; i < QOS_BODIES.length; i++) {
      await withTimeout(waitFor(() => qosReceived.length >= i + 1, 5000, `prefetch delivery ${i + 1}`), 6000, `prefetch delivery ${i + 1}`);
      if (qosReceived[i].content.toString('utf8') !== QOS_BODIES[i]) fail(`prefetch delivery ${i + 1} body mismatch`);
      ch.ack(qosReceived[i]);
    }
    await withTimeout(ch.cancel(qosConsumer.consumerTag), 10000, 'qos consumer cancel');
    note('basic.qos prefetch=1 enforced: one outstanding delivery until acknowledgement');

    // ---- basic.nack(requeue=true) and redelivery flag ----
    const NACK_QUEUE = 'node-nack-q';
    const NACK_BODY = 'node-nack-redelivery';
    await withTimeout(ch.assertQueue(NACK_QUEUE, { durable: false, exclusive: true }), 10000, 'nack queue.declare');
    await withTimeout(
      new Promise((res, rej) => ch.sendToQueue(NACK_QUEUE, Buffer.from(NACK_BODY), {}, (err) => err ? rej(err) : res())),
      10000, 'nack publish'
    );
    await withTimeout(ch.waitForConfirms(), 10000, 'nack publish confirm');
    const firstNack = await withTimeout(ch.get(NACK_QUEUE, { noAck: false }), 10000, 'nack basic.get');
    if (firstNack === false) {
      fail('nack basic.get returned empty after publish');
    } else {
      ch.nack(firstNack, false, true);
      const redelivery = await withTimeout(ch.get(NACK_QUEUE, { noAck: false }), 10000, 'nack redelivery get');
      if (redelivery === false) {
        fail('basic.nack(requeue=true) did not requeue message');
      } else {
        if (redelivery.content.toString('utf8') !== NACK_BODY) fail('nack redelivery body mismatch');
        if (!redelivery.fields.redelivered) fail('nack redelivery flag was not set');
        ch.ack(redelivery);
        note('basic.nack(requeue=true) redelivered the same body with redelivered=true');
      }
    }

    // ---- basic.reject(requeue=true) and redelivery flag ----
    const REJECT_QUEUE = 'node-reject-q';
    const REJECT_BODY = 'node-reject-redelivery';
    await withTimeout(ch.assertQueue(REJECT_QUEUE, { durable: false, exclusive: true }), 10000, 'reject queue.declare');
    await withTimeout(
      new Promise((res, rej) => ch.sendToQueue(REJECT_QUEUE, Buffer.from(REJECT_BODY), {}, (err) => err ? rej(err) : res())),
      10000, 'reject publish'
    );
    await withTimeout(ch.waitForConfirms(), 10000, 'reject publish confirm');
    const firstReject = await withTimeout(ch.get(REJECT_QUEUE, { noAck: false }), 10000, 'reject basic.get');
    if (firstReject === false) {
      fail('reject basic.get returned empty after publish');
    } else {
      ch.reject(firstReject, true);
      const redelivery = await withTimeout(ch.get(REJECT_QUEUE, { noAck: false }), 10000, 'reject redelivery get');
      if (redelivery === false) {
        fail('basic.reject(requeue=true) did not requeue message');
      } else {
        if (redelivery.content.toString('utf8') !== REJECT_BODY) fail('reject redelivery body mismatch');
        if (!redelivery.fields.redelivered) fail('reject redelivery flag was not set');
        ch.ack(redelivery);
        note('basic.reject(requeue=true) redelivered the same body with redelivered=true');
      }
    }

    // ---- basic.return for a mandatory unroutable publish ----
    let returned = null;
    ch.on('return', (msg) => { returned = msg; });
    await withTimeout(
      new Promise((res, rej) => {
        ch.publish(EXCH, UNROUTABLE_RK, Buffer.from('node-unroutable', 'utf8'), { mandatory: true }, (err) => (err ? rej(err) : res()));
      }),
      10000, 'mandatory publish'
    );
    try {
      await waitFor(() => returned !== null, 5000, 'basic.return');
      note(`basic.return received for '${UNROUTABLE_RK}' (replyCode=${returned.fields && returned.fields.replyCode})`);
    } catch (e) {
      fail(`basic.return not received: ${e.message}`);
    }
    // ---- multiple consumers on one connection ----
    const mcCh = await withTimeout(conn.createChannel(), 10000, 'multiple-consumer channel');
    const MC_QUEUE = 'node-multiple-consumers-q';
    await withTimeout(mcCh.assertQueue(MC_QUEUE, { durable: false, exclusive: true }), 10000, 'multiple-consumer queue');
    const mcCounts = new Map();
    const mcConsumers = [];
    await withTimeout(mcCh.prefetch(1), 10000, 'multiple-consumer prefetch=1');
    for (const name of ['a', 'b']) {
      const consumer = await withTimeout(mcCh.consume(MC_QUEUE, (msg) => {
        if (msg === null) return;
        mcCounts.set(name, (mcCounts.get(name) || 0) + 1);
        mcCh.ack(msg);
      }, { noAck: false }), 10000, `multiple-consumer ${name}`);
      mcConsumers.push(consumer.consumerTag);
    }
    for (let i = 0; i < 6; i++) {
      mcCh.sendToQueue(MC_QUEUE, Buffer.from(`node-mc-${i}`));
      await withTimeout(
        waitFor(() => [...mcCounts.values()].reduce((a, b) => a + b, 0) >= i + 1,
          5000, `multiple-consumer delivery ${i + 1}`),
        5500, `multiple-consumer delivery ${i + 1}`
      );
    }
    await withTimeout(waitFor(() => [...mcCounts.values()].reduce((a, b) => a + b, 0) === 6, 5000, 'multiple-consumer deliveries'), 5500, 'multiple-consumer deliveries');
    if ((mcCounts.get('a') || 0) > 0 && (mcCounts.get('b') || 0) > 0) {
      note(`multiple consumers per connection PASS (same connection/channel; counts=${JSON.stringify(Object.fromEntries(mcCounts))})`);
    } else {
      fail(`multiple consumers did not both receive work: ${JSON.stringify(Object.fromEntries(mcCounts))}`);
    }
    for (const tag of mcConsumers) await withTimeout(mcCh.cancel(tag), 10000, 'multiple-consumer cancel');
    await withTimeout(mcCh.close(), 10000, 'multiple-consumer channel close');

    // ---- channel transactions: staged publish, commit and rollback ----
    const txCh = await withTimeout(conn.createChannel(), 10000, 'transaction channel');
    const TX_QUEUE = 'node-transactions-q';
    await withTimeout(txCh.assertQueue(TX_QUEUE, { durable: false, exclusive: true }), 10000, 'transaction queue');
    await withTimeout(txCh.rpc(defs.TxSelect, { nowait: false }, defs.TxSelectOk), 10000, 'tx.select');
    txCh.sendToQueue(TX_QUEUE, Buffer.from('node-tx-commit'));
    const staged = await withTimeout(txCh.get(TX_QUEUE, { noAck: false }), 10000, 'staged transaction get');
    if (staged !== false) fail('transaction publish became visible before tx.commit');
    await withTimeout(txCh.rpc(defs.TxCommit, {}, defs.TxCommitOk), 10000, 'tx.commit');
    const committed = await withTimeout(txCh.get(TX_QUEUE, { noAck: false }), 10000, 'committed transaction get');
    if (committed === false || committed.content.toString('utf8') !== 'node-tx-commit') {
      fail('tx.commit did not make the staged publish visible');
    } else {
      txCh.ack(committed);
    }
    txCh.sendToQueue(TX_QUEUE, Buffer.from('node-tx-rollback'));
    await withTimeout(txCh.rpc(defs.TxRollback, {}, defs.TxRollbackOk), 10000, 'tx.rollback');
    const rolledBack = await withTimeout(txCh.get(TX_QUEUE, { noAck: false }), 10000, 'rolled-back transaction get');
    if (rolledBack !== false) fail('tx.rollback left the staged publish visible');
    else note('transactions PASS (staging hidden, commit visible, rollback discarded)');
    await withTimeout(txCh.close(), 10000, 'transaction channel close');
  } catch (e) {
    fail(`fatal: ${e && e.message ? e.message : e}`);
  } finally {
    if (conn) {
      try {
        await withTimeout(conn.close(), 5000, 'connection.close');
      } catch (_) {
        /* broker teardown is the runner's job; ignore close gaps */
      }
    }
  }

  try {
    if (process.env.HYRX_SKIP_INFLIGHT_DISCONNECT !== '1') {
      await probeInFlightDisconnect();
    }
  } catch (e) {
    fail(`in-flight disconnect: ${e && e.message ? e.message : e}`);
  }

  for (const n of notes) console.log(`  ${n}`);
  if (failures.length === 0) {
    console.log('NODE_INTEROP=PASS');
    process.exit(0);
  }
  console.log('NODE_INTEROP=FAIL');
  for (const f of failures) console.log(`  ${f}`);
  process.exit(1);
}

process.on('unhandledRejection', (e) => fail(`unhandledRejection: ${e && e.message ? e.message : e}`));
main();