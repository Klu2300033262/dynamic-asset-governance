import { chromium } from "playwright";
import { mkdirSync } from "node:fs";

const BASE = "http://127.0.0.1:3000";
const OUT = "C:\\dynamic-asset-governance\\screenshots";
const USER = process.env.DASH_USER;
const PASS = process.env.DASH_PASS;
if (!USER || !PASS) {
  console.error("Set DASH_USER and DASH_PASS environment variables.");
  process.exit(1);
}
mkdirSync(OUT, { recursive: true });

const browser = await chromium.launch();
const context = await browser.newContext({ viewport: { width: 1680, height: 950 } });
const page = await context.newPage();

// Sign in through the real login form.
await page.goto(`${BASE}/login`, { waitUntil: "networkidle" });
await page.getByLabel("Username").fill(USER);
await page.getByLabel("Password").fill(PASS);
await page.getByRole("button", { name: "Sign in" }).click();
await page.waitForURL(`${BASE}/`, { timeout: 30000 });
console.log("signed in");

const shots = [
  { url: "/discovery", file: "01_static_runtime_asset_discovery.png", graph: true },
  { url: "/assets", file: "02_dynamic_asset_registration.png", graph: false },
  { url: "/reconciliation", file: "03_registry_reconciliation.png", graph: false },
  { url: "/lineage", file: "04_dependency_validation_asset_lineage.png", graph: true },
];

for (const shot of shots) {
  await page.goto(`${BASE}${shot.url}`, { waitUntil: "networkidle" });
  // The app does not persist the theme, so enable light mode after each load.
  await page.evaluate(() => document.documentElement.classList.add("theme-light"));
  if (shot.graph) {
    await page.waitForSelector(".react-flow__node", { timeout: 20000 }).catch(() => {});
  }
  await page.waitForTimeout(2500);
  await page.screenshot({ path: `${OUT}\\${shot.file}`, fullPage: true });
  console.log("saved", shot.file);
}

await browser.close();
console.log("done");
