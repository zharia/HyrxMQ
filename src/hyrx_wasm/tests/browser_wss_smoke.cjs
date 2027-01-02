const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { chromium } = require('playwright');

const port = 8765;
const base = `http://127.0.0.1:${port}`;
const server = spawn('python3', [
  '-m', 'http.server', String(port), '--bind', '127.0.0.1',
  '--directory', process.cwd()
], { stdio: 'ignore' });

async function waitForHttp() {
  for (let i = 0; i < 80; i++) {
    try {
      const response = await fetch(base);
      if (response.ok) return;
    } catch {}
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  throw new Error('Static fixture server did not start');
}

(async () => {
  let browser;
  try {
    await waitForHttp();
    browser = await chromium.launch({
      headless: true,
      args: ['--ignore-certificate-errors']
    });
    const context = await browser.newContext({ ignoreHTTPSErrors: true });
    const page = await context.newPage();
    const pageErrors = [];
    page.on('pageerror', error => pageErrors.push(error.message));
    await page.goto(`${base}/src/hyrx_wasm/tests/browser_smoke.html`, {
      waitUntil: 'load'
    });

    const config = {
      url: process.env.HYRX_WSS_URL ?? 'wss://localhost:5699/ws',
      username: process.env.HYRX_WSS_USERNAME ?? 'admin',
      password: process.env.HYRX_WSS_PASSWORD ?? 'ci-test-only-credential',
      queue: `hyrxwasm-browser-wss-${process.pid}-${Date.now()}`,\n      exchange: `hyrxwasm-browser-wss-ex-${process.pid}-${Date.now()}`,
      body: 'HyrxWASM Chromium browser AMQP 0-9-1 over WSS'
    };
    const result = await page.evaluate(async config => {
      const [{ AMQPWebSocketTransport }, { AMQPWebSocketClient }, { field }] =
        await Promise.all([
          import('/src/hyrx_wasm/js/amqp_websocket.js'),
          import('/src/hyrx_wasm/js/amqp_websocket_client.js'),
          import('/src/hyrx_wasm/js/amqp_semantics.js')
        ]);
      const transport = new AMQPWebSocketTransport(config.url);
      const client = new AMQPWebSocketClient(transport, {
        username: config.username,
        password: config.password,
        virtualHost: '/',
        heartbeat: 5,
        timeoutMs: 10000,
        maxMessageBytes: 1024 * 1024
      });
      let channel;
      try {
        await client.connect();
        channel = await client.openChannel(1);
        await channel.confirmSelect();
        await channel.declareExchange(config.exchange, 'direct');
        await channel.declareQueue(config.queue, {
          exclusive: true,
          autoDelete: true
        });
        const payload = new TextEncoder().encode(config.body);
        const published = channel.publish('', config.queue, payload, {
          properties: {
            contentType: 'text/plain',
            messageId: 'hyrxwasm-browser-wss',
            headers: new Map([['transport', field('longstr', 'chromium')]])
          }
        });
        if (!published.sent) throw new Error('Basic.Publish was not sent');
        await channel.waitForConfirm(published.sequence);
        const delivery = await channel.get(config.queue);
        if (!delivery) throw new Error('Basic.Get returned no message');
        if (new TextDecoder().decode(delivery.body) !== config.body) {
          throw new Error('Browser WSS payload mismatch');
        }
        if (delivery.properties.headers.get('transport')?.value !== 'chromium') {
          throw new Error('Browser WSS field-table header mismatch');
        }
        channel.acknowledge(delivery.deliveryTag);

        // Verify mandatory return content is delivered before the corresponding
        // publisher confirmation and retains the original body.
        const returnedBody = config.body + ':unroutable';
        const returnedPublish = channel.publish(
          config.exchange, 'no-binding', new TextEncoder().encode(returnedBody),
          { mandatory: true }
        );
        await channel.waitForConfirm(returnedPublish.sequence);
        const returned = await channel.nextReturn();
        if (returned.replyCode !== 312 || new TextDecoder().decode(returned.body) !== returnedBody) {
          throw new Error('Mandatory basic.return did not preserve reply/body');
        }

        // Exercise the asynchronous consumer path and negotiated QoS over the
        // live browser socket, not merely the synchronous Basic.Get path.
        await channel.qos({ prefetchCount: 1, global: false });
        const consumerTag = await channel.consume(config.queue, { noAck: false });
        const consumedBody = config.body + ':consumer';
        const consumerPublish = channel.publish('', config.queue, new TextEncoder().encode(consumedBody));
        await channel.waitForConfirm(consumerPublish.sequence);
        const pushed = await channel.nextDelivery();
        if (pushed.consumerTag !== consumerTag) {
          throw new Error('Basic.Deliver consumer tag mismatch');
        }
        if (new TextDecoder().decode(pushed.body) !== consumedBody) {
          throw new Error('Basic.Deliver body mismatch');
        }
        channel.reject(pushed.deliveryTag, true);
        const redelivered = await channel.nextDelivery();
        if (!redelivered.redelivered) {
          throw new Error('Basic.Reject requeue did not set redelivered');
        }
        if (new TextDecoder().decode(redelivered.body) !== consumedBody) {
          throw new Error('Redelivered body mismatch');
        }
        channel.acknowledge(redelivered.deliveryTag);
        await channel.cancel(consumerTag);

        const deleted = await channel.deleteQueue(config.queue, { ifEmpty: true });
        await channel.deleteExchange(config.exchange);
        await channel.close();
        channel = undefined;
        await client.close();
        return {
          state: client.state,
          queue: config.queue,
          bytes: delivery.body.byteLength,
          deleted: deleted.messageCount
        };
      } catch (error) {
        try { if (channel?.state === 'open') await channel.close(); } catch {}
        try { await client.close(); } catch {}
        throw error;
      }
    }, config);
    assert.equal(result.state, 'closed');
    assert.equal(result.queue, config.queue);
    assert.equal(result.bytes, new TextEncoder().encode(config.body).byteLength);
    assert.equal(result.deleted, 0);
    assert.deepEqual(pageErrors, []);
    process.stdout.write('Chromium live WSS AMQP 0-9-1 round trip passed: ' +
      JSON.stringify(result) + '\\n');
  } finally {
    if (browser) await browser.close();
    server.kill('SIGTERM');
  }
})().catch(error => {
  process.stderr.write((error?.stack ?? String(error)) + '\\n');
  process.exitCode = 1;
});
