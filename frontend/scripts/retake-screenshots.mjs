import { chromium } from "playwright";

const BASE = "http://127.0.0.1:3000";
const OUT = "C:\\dynamic-asset-governance\\screenshots";
const USER = process.env.DASH_USER;
const PASS = process.env.DASH_PASS;
if (!USER || !PASS) {
  console.error("Set DASH_USER and DASH_PASS environment variables.");
  process.exit(1);
}

const browser = await chromium.launch();
const context = await browser.newContext({ viewport: { width: 1680, height: 950 } });
const page = await context.newPage();

await page.goto(`${BASE}/login`, { waitUntil: "networkidle" });
await page.getByLabel("Username").fill(USER);
await page.getByLabel("Password").fill(PASS);
await page.getByRole("button", { name: "Sign in" }).click();
await page.waitForURL(`${BASE}/`, { timeout: 30000 });
console.log("signed in");

// Asset registry with the wine asset's evidence panel open.
await page.goto(`${BASE}/assets`, { waitUntil: "networkidle" });
await page.evaluate(() => document.documentElement.classList.add("theme-light"));
await page.getByText("wine_quality_scored.csv", { exact: true }).first().click();
await page.waitForTimeout(2000);
await page.evaluate(() => window.scrollTo(0, 0));
await page.waitForTimeout(500);
await page.screenshot({ path: `${OUT}\\02_dynamic_asset_registration.png`, fullPage: true });
console.log("saved 02 with asset evidence");

// Reconciliation history, viewport-sized so the newest records stay prominent.
await page.goto(`${BASE}/reconciliation`, { waitUntil: "networkidle" });
await page.evaluate(() => document.documentElement.classList.add("theme-light"));
await page.waitForTimeout(2500);
await page.screenshot({ path: `${OUT}\\03_registry_reconciliation.png`, fullPage: false });
console.log("saved 03 viewport");

await browser.close();
console.log("done");
