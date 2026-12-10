import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { chromium } from "playwright";
import { createServer } from "vite";

test("upgrade confirmation shows executable changes when capability labels are unchanged", async (t) => {
  const root = fileURLToPath(new URL("../", import.meta.url));
  const server = await createServer({ root, server: { host: "127.0.0.1", port: 0 } });
  await server.listen();
  t.after(() => server.close());
  const browser = await chromium.launch({ executablePath: process.env.OUTFLARE_TEST_CHROMIUM || undefined });
  t.after(() => browser.close());
  const page = await browser.newPage();
  await page.goto(new URL("tests/fixtures/connector-plugin-review.html", server.resolvedUrls.local[0]).href);
  await page.getByRole("button", {name: "Review package"}).click();
  await page.getByRole("button", {name: "Apply package"}).click();
  const dialog = page.getByRole("alertdialog");
  await dialog.waitFor();
  for (const label of ["Added: CredsRefresher", "Added: balance", "Removed: status"]) {
    assert.equal(await dialog.getByText(label, {exact: true}).count(), 1, label);
  }
  await dialog.getByRole("button", {name: "Cancel"}).click();
  assert.equal(await dialog.count(), 0);
});
