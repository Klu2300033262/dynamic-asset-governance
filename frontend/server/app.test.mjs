import test from "node:test";
import assert from "node:assert/strict";
import { createServer } from "node:http";

function listen(server) {
  return new Promise((resolve) => server.listen(0, "127.0.0.1", () => resolve(server.address().port)));
}

function close(server) {
  return new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("BFF keeps Basic credentials server-side and issues a short-lived HttpOnly cookie", async (t) => {
  const expectedAuthorization = `Basic ${Buffer.from("admin:secret-password").toString("base64")}`;
  let proxiedAuthorization;
  const api = createServer((req, res) => {
    res.setHeader("Content-Type", "application/json");
    if (req.url === "/auth/session") {
      if (req.headers.authorization !== expectedAuthorization) {
        res.writeHead(401).end(JSON.stringify({ detail: "invalid" }));
      } else {
        res.end(JSON.stringify({
          username: "admin",
          role: "Admin",
          capabilities: { read: true, operate: true, admin: true },
        }));
      }
      return;
    }
    if (req.url === "/assets") {
      proxiedAuthorization = req.headers.authorization;
      res.end(JSON.stringify([{ asset_name: "input.csv" }]));
      return;
    }
    res.writeHead(404).end(JSON.stringify({ detail: "not found" }));
  });
  const apiPort = await listen(api);
  process.env.REGISTRY_API_URL = `http://127.0.0.1:${apiPort}`;
  const { app } = await import("./app.mjs");
  const dashboard = app.listen(0, "127.0.0.1");
  await new Promise((resolve) => dashboard.once("listening", resolve));
  t.after(async () => {
    await close(dashboard);
    await close(api);
  });

  const dashboardPort = dashboard.address().port;
  const origin = `http://127.0.0.1:${dashboardPort}`;
  const login = await fetch(`${origin}/bff/auth/login`, {
    method: "POST",
    headers: { Origin: origin, "Content-Type": "application/json" },
    body: JSON.stringify({ username: "admin", password: "secret-password" }),
  });
  assert.equal(login.status, 200);
  const loginBody = await login.json();
  assert.equal(loginBody.username, "admin");
  assert.equal(JSON.stringify(loginBody).includes("secret-password"), false);
  const cookie = login.headers.get("set-cookie");
  assert.match(cookie, /HttpOnly/);
  assert.match(cookie, /SameSite=Strict/);
  assert.match(cookie, /Max-Age=1800/);
  const sessionCookie = cookie.split(";")[0];

  const session = await fetch(`${origin}/bff/auth/session`, { headers: { Cookie: sessionCookie } });
  assert.equal(session.status, 200);
  assert.equal((await session.json()).role, "Admin");

  const assets = await fetch(`${origin}/bff/api/assets`, { headers: { Cookie: sessionCookie } });
  assert.equal(assets.status, 200);
  assert.equal(proxiedAuthorization, expectedAuthorization);
  assert.deepEqual(await assets.json(), [{ asset_name: "input.csv" }]);

  const blockedRepair = await fetch(`${origin}/bff/api/repairs/execute`, {
    method: "POST",
    headers: { Cookie: sessionCookie, Origin: origin, "Content-Type": "application/json" },
    body: "{}",
  });
  assert.equal(blockedRepair.status, 404);
});

test("BFF rejects cross-origin state-changing requests", async (t) => {
  process.env.REGISTRY_API_URL = "http://127.0.0.1:1";
  const { app } = await import("./app.mjs");
  const dashboard = app.listen(0, "127.0.0.1");
  await new Promise((resolve) => dashboard.once("listening", resolve));
  t.after(() => close(dashboard));
  const origin = `http://127.0.0.1:${dashboard.address().port}`;
  const response = await fetch(`${origin}/bff/auth/logout`, {
    method: "POST",
    headers: { Origin: "https://attacker.invalid" },
  });
  assert.equal(response.status, 403);
  const proxiedMutation = await fetch(`${origin}/bff/api/governance/reviews/2/assign`, {
    method: "POST",
    headers: {
      Origin: "https://attacker.invalid",
      "Content-Type": "application/json",
    },
    body: "{}",
  });
  assert.equal(proxiedMutation.status, 403);
});
