// Real browser, local fixture, no paid reads. All API requests are mocked.
import { chromium } from 'playwright';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createServer } from 'node:net';
import { fileURLToPath } from 'node:url';

const port = await new Promise(resolve => {
  const srv = createServer().listen(0, '127.0.0.1', () => { const p = srv.address().port; srv.close(() => resolve(p)); });
});
const origin = `http://127.0.0.1:${port}`;
const server = spawn(process.execPath, ['node_modules/vite/bin/vite.js', '--host', '127.0.0.1', '--port', String(port), '--strictPort'], {
  cwd: fileURLToPath(new URL('../', import.meta.url)), stdio: 'pipe',
});
let log = ''; server.stdout.on('data', b => { log += b; }); server.stderr.on('data', b => { log += b; });
const brand = '10000000-0000-0000-0000-000000000001', site = '20000000-0000-0000-0000-000000000001';
const goany = { integration_id: '30000000-0000-0000-0000-000000000001', name: 'GoAnyAPI account', connector: 'goanyapi' };
const dfs = { integration_id: '30000000-0000-0000-0000-000000000002', name: 'DFS account', connector: 'dataforseo' };
const base = `/v1/brands/${brand}`, ranks = `${base}/seo-sites/${site}/rankings`, host = 'northpeak.example';
const tracked = { id: '40000000-0000-0000-0000-000000000001', keyword: 'old keyword', integration_id: dfs.integration_id,
  device: 'desktop', country: 'US', frequency: 'weekly', status: 'active', position: null, previous_position: null, best_position: null, last_checked_at: null };
const settings = `/v1/workspaces/ws/seo/${goany.integration_id}/settings`;
const tools = { id: goany.integration_id, name: goany.name, connector: goany.connector, reports: ['overview'], country: 'US', sync: 'off',
  domains_set: true, domains: [{ host }], budget: { unit: 'API unit', limit: 100, spent: 0, default: true }, link_rows: 0, competitor_read_days: 30 };
const fixture = `${origin}/tests/fixtures/goanyapi-seo.html`;
let mixed = false, browser;
const writes = [], unexpected = [], errors = [];
try {
  for (let i = 0; i < 100 && !log.includes('ready in'); i++) await new Promise(r => setTimeout(r, 200));
  browser = await chromium.launch({ headless: true, args: ['--no-sandbox'], executablePath: process.env.OUTFLARE_TEST_CHROMIUM || undefined });
  const page = await browser.newPage({ viewport: { width: 1300, height: 900 } });
  page.setDefaultTimeout(12000);
  page.on('pageerror', e => errors.push(e.message));
  await page.route('**/*', async route => {
    const req = route.request(), url = new URL(req.url()), p = url.pathname, m = req.method();
    if (url.origin !== origin) { unexpected.push(req.url()); return route.abort(); }
    if (!p.startsWith('/v1/')) return route.continue();
    let body;
    if (m !== 'GET') writes.push({ path: p, method: m, body: req.postDataJSON() });
    if (m === 'GET' && p === '/v1/workspaces/ws/brands') body = { data: [{ id: brand, name: 'Northpeak', handle: 'northpeak', status: 'active', timezone: 'UTC' }] };
    else if (m === 'GET' && p === `${base}/seo-sites`) body = { data: [{ id: site, host }] };
    else if (m === 'GET' && p === `${base}/seo-sites/${site}/search`) body = { data: [], source: null, totals: null };
    else if (m === 'GET' && p === ranks) body = { data: mixed ? [tracked] : [], connections: mixed ? [dfs, goany] : [goany], connection: mixed ? dfs : null, imports: [] };
    else if (m === 'POST' && p === ranks) body = { added: 1, skipped: 0 };
    else if (m === 'PATCH' && p === `${ranks}/${tracked.id}`) { tracked.integration_id = req.postDataJSON().integration_id; body = tracked; }
    else if (m === 'GET' && p === `${base}/seo`) body = { data: [tools] };
    else if (m === 'PUT' && p === settings) body = { ok: true };
    else { unexpected.push(`${m} ${p}`); return route.fulfill({ status: 404, json: {} }); }
    return route.fulfill({ json: body });
  });

  async function openRanks() {
    await page.goto(fixture);
    await page.getByRole('tab', { name: 'Rankings' }).click();
    await page.getByLabel('Check with', { exact: true }).waitFor();
  }
  async function track(keyword) {
    await page.getByLabel('Keywords', { exact: true }).fill(keyword);
    await Promise.all([page.waitForResponse(r => r.url().endsWith(ranks) && r.request().method() === 'POST'), page.getByRole('button', { name: 'Track', exact: true }).click()]);
    assert.deepEqual(writes.at(-1), { path: ranks, method: 'POST', body: { keywords: [keyword], device: 'desktop', integration_id: goany.integration_id } });
  }
  await openRanks();
  const picker = page.getByLabel('Check with', { exact: true });
  assert.equal(await picker.inputValue(), goany.integration_id, 'single explicit-only source is not mistaken for no connection');
  assert.equal(writes.length, 0, 'opening rankings is free');
  await track('new keyword');

  mixed = true;
  await openRanks();
  assert.equal(await picker.inputValue(), dfs.integration_id, 'adding GoAnyAPI must not replace the existing default');
  await picker.selectOption(goany.integration_id);
  await track('keyword on the cheaper account');
  await page.setViewportSize({ width: 390, height: 844 });
  const existing = page.locator('select[aria-label="Check old keyword with"]:visible');
  assert.equal(await existing.inputValue(), dfs.integration_id);
  await Promise.all([page.waitForResponse(r => r.request().method() === 'PATCH'), existing.selectOption(goany.integration_id)]);
  assert.deepEqual(writes.at(-1), { path: `${ranks}/${tracked.id}`, method: 'PATCH', body: { integration_id: goany.integration_id } });

  await page.goto(`${fixture}?tools`);
  await page.getByText('0 credits of 100 credits spent this month', { exact: false }).waitFor();
  await page.getByText('weekly snapshots off', { exact: false }).waitFor();
  assert.equal(await page.getByRole('heading', { name: `Keywords ${host} ranks for` }).count(), 0);
  await page.getByRole('button', { name: 'Settings' }).click();
  const budget = page.getByLabel('Monthly budget (GoAnyAPI credits)');
  assert.equal(await budget.getAttribute('step'), '1');
  assert.equal(await page.getByLabel('Country', { exact: true }).count(), 0);
  assert.equal(await page.getByLabel('Read each competitor', { exact: false }).count(), 0);
  assert.equal(await page.getByLabel('Backlinks read a week', { exact: false }).count(), 0);
  assert.equal(await page.getByLabel('Weekly snapshots').inputValue(), 'off');
  await budget.fill('27');
  await Promise.all([page.waitForResponse(r => r.request().method() === 'PUT'), page.getByRole('button', { name: 'Save', exact: true }).click()]);
  assert.deepEqual(writes.at(-1), { path: settings, method: 'PUT', body: { domains: [host], monthly_budget: 27, sync: 'off' } });
  assert.equal(writes.length, 4, 'no background sync, live provider read, or unrequested changes');
  assert.deepEqual(unexpected, []);
  assert.deepEqual(errors, []);
  console.log('goanyapi-seo: explicit tracking, existing default, mobile source switch, and paid snapshot settings OK');
} catch (e) { console.error(log); throw e; }
finally { await browser?.close(); server.kill(); }
