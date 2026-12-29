const { chromium } = require("playwright");
const assert = require("node:assert/strict");
(async () => {
  const browser = await chromium.launch({headless:true, channel:"chrome"});
  try {
    const page = await browser.newPage();
    const forbidden = [];
    page.on("request", request => {
      const url = new URL(request.url());
      if (url.origin !== "http://127.0.0.1:8765" || url.pathname.startsWith("/api/")) forbidden.push(url.href);
    });
    await page.goto("http://127.0.0.1:8765/_site/");
    await page.locator("#dashboard").waitFor();
    assert.ok(await page.locator("#policies button").count() > 1);
    await page.locator("#policies button").last().click();
    assert.equal(await page.locator("#policies button").last().getAttribute("aria-pressed"), "true");
    await page.locator("#audit-tab").click();
    assert.equal(await page.locator("#token, #purge, #operator").count(), 0);
    assert.equal(forbidden.length,0);
  } finally { await browser.close(); }
})().catch(error => { console.error(error); process.exitCode=1; });
