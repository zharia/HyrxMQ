'use strict';

const assert = require('node:assert/strict');
const { chromium, firefox, webkit } = require('playwright');

const baseURL = process.env.HYRXWASM_BROWSER_BASE_URL || 'http://127.0.0.1:8765';
const browserTypes = [
  ['chromium', chromium],
  ['firefox', firefox],
  ['webkit', webkit]
];

(async () => {
  for (const [name, browserType] of browserTypes) {
    const browser = await browserType.launch({ headless: true });
    try {
      const page = await browser.newPage();
      const pageErrors = [];
      page.on('pageerror', error => pageErrors.push(error.message));
      const response = await page.goto(
        `${baseURL}/src/hyrx_wasm/tests/browser_smoke.html`,
        { waitUntil: 'load' }
      );
      assert.equal(response.status(), 200, `${name}: browser fixture failed to load`);
      const result = await page.evaluate(async () => {
        if (typeof WebAssembly !== 'object' || typeof BigInt !== 'function') {
          throw new Error('Required WebAssembly or BigInt runtime capability is absent');
        }
        return await window.runHyrxBrowserSmoke();
      });
      assert.deepEqual(result.payload, [0x42, 0x52, 0x4f, 0x57, 0x53, 0x45, 0x52]);
      assert.equal(result.messageId, '18364758544493064720');
      assert.equal(result.deliveryCount, 1);
      assert.equal(result.acknowledged, 1);
      assert.equal(result.queues, 1);
      assert.equal(result.consumers, 0);
      assert.deepEqual(pageErrors, [], `${name}: uncaught browser errors`);
      console.log(`HYRXWASM_BROWSER=PASS browser=${name} version=${browser.version()} abi=1.2`);
    } finally {
      await browser.close();
    }
  }
})().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
