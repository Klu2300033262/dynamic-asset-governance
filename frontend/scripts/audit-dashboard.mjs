import { chromium } from "playwright";
import { writeFileSync } from "node:fs";

const BASE = "http://127.0.0.1:3000";
const USER = process.env.DASH_USER;
const PASS = process.env.DASH_PASS;
const OUT = process.env.AUDIT_OUT || "audit-results.json";
if (!USER || !PASS) { console.error("Set DASH_USER/DASH_PASS"); process.exit(1); }

const results = { security: {}, pages: [], diagrams: [] };
const browser = await chromium.launch();
const context = await browser.newContext({ viewport: { width: 1680, height: 950 } });
const page = await context.newPage();

const consoleErrors = [];
const failedRequests = [];
page.on("console", (m) => { if (m.type() === "error") consoleErrors.push(m.text().slice(0, 200)); });
page.on("response", (r) => {
  if (r.status() >= 400) failedRequests.push({ url: r.url().replace(BASE, ""), status: r.status() });
});

// 1. Unauthenticated access must land on the login route.
await page.goto(`${BASE}/monitoring`, { waitUntil: "networkidle" });
results.security.unauthenticated_redirects_to_login = page.url().includes("/login");
const expected401s = failedRequests.filter((f) => f.status === 401).length;
results.security.unauthenticated_api_calls_rejected_401 = expected401s > 0;
consoleErrors.length = 0; failedRequests.length = 0;

// 2. Sign in through the real form.
await page.getByLabel("Username").fill(USER);
await page.getByLabel("Password").fill(PASS);
await page.getByRole("button", { name: "Sign in" }).click();
await page.waitForURL(/\/(monitoring)?$/, { timeout: 30000 }).catch(() => {});
results.security.login_succeeded = !page.url().includes("/login");

// 3. Credentials must not appear in browser storage; cookie must be HttpOnly.
const storage = await page.evaluate(() => ({
  local: JSON.stringify(localStorage),
  session: JSON.stringify(sessionStorage),
  cookieVisibleToJs: document.cookie,
}));
results.security.credentials_in_localStorage = storage.local.includes(PASS) || storage.local.toLowerCase().includes("password");
results.security.credentials_in_sessionStorage = storage.session.includes(PASS);
results.security.session_cookie_visible_to_js = storage.cookieVisibleToJs.includes("dag_session");
const cookies = await context.cookies(BASE);
const sess = cookies.find((c) => c.name === "dag_session");
results.security.cookie = sess ? { httpOnly: sess.httpOnly, sameSite: sess.sameSite } : null;

// 4. Audit every route.
const routes = [
  ["/", "Overview"],
  ["/assets", "Asset registry"],
  ["/discovery", "Discovery (static + runtime)"],
  ["/lineage", "Lineage"],
  ["/executions", "Executions / activation"],
  ["/reconciliation", "Reconciliation"],
  ["/monitoring", "Monitoring & alerts"],
  ["/repairs", "Activation repair"],
  ["/reviews", "Operator governance"],
  ["/access", "Access & audit"],
];

for (const [route, name] of routes) {
  consoleErrors.length = 0; failedRequests.length = 0;
  const apiCalls = new Set();
  const listener = (r) => { const u = r.url(); if (u.includes("/bff/api/")) apiCalls.add(u.replace(`${BASE}/bff/api`, "").split("?")[0]); };
  page.on("response", listener);
  await page.goto(`${BASE}${route}`, { waitUntil: "networkidle" });
  await page.waitForTimeout(2000);
  const heading = await page.locator("main h1").first().innerText().catch(() => "");
  const flowNodes = await page.locator(".react-flow__node").count();
  const flowEdges = await page.locator(".react-flow__edge").count();
  const tableRows = await page.locator("main table tbody tr").count();
  page.off("response", listener);
  results.pages.push({
    route, name, heading,
    apiCalls: [...apiCalls].sort(),
    consoleErrors: [...consoleErrors],
    failedRequests: [...failedRequests],
    flowNodes, flowEdges, tableRows,
  });
}

// 5. Diagram interactivity on the lineage page.
await page.goto(`${BASE}/lineage`, { waitUntil: "networkidle" });
await page.waitForSelector(".react-flow__node", { timeout: 15000 }).catch(() => {});
const zoomIn = page.locator('button[title="zoom in"], .react-flow__controls-zoomin').first();
const fitView = page.locator('button[title="fit view"], .react-flow__controls-fitview').first();
results.diagrams.push({
  page: "lineage",
  controlsPresent: (await zoomIn.count()) > 0 && (await fitView.count()) > 0,
  zoomWorks: await zoomIn.click().then(() => true).catch(() => false),
  fitWorks: await fitView.click().then(() => true).catch(() => false),
  nodeCount: await page.locator(".react-flow__node").count(),
  edgeCount: await page.locator(".react-flow__edge").count(),
});

// 6. The BFF proxy must refuse privileged non-allowlisted routes.
const proxyProbe = await page.evaluate(async () => {
  const results = {};
  results.assetRegistration = (await fetch("/bff/api/assets", {
    method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ asset_name: "audit-probe.csv", asset_path: "x", asset_type: "csv" }),
  })).status;
  results.repairExecution = (await fetch("/bff/api/repairs/execute", {
    method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ asset_name: "x", target_dag_id: "y", source_run_id: "z" }),
  })).status;
  results.historicalDisposition = (await fetch("/bff/api/scheduling/historical-runs/dispositions", {
    method: "POST", headers: { "Content-Type": "application/json" }, body: "{}",
  })).status;
  return results;
});
results.security.proxy_blocks_privileged_routes = proxyProbe;

await browser.close();
writeFileSync(OUT, JSON.stringify(results, null, 2));
console.log("audit complete ->", OUT);
