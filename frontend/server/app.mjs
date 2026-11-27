import { randomBytes } from "node:crypto";
import path from "node:path";
import { fileURLToPath } from "node:url";
import express from "express";
import { isAllowedProxyRequest } from "./security.mjs";

const app = express();
const sessions = new Map();
const loginAttempts = new Map();
const API_URL = (process.env.REGISTRY_API_URL || "http://127.0.0.1:8000").replace(/\/+$/, "");
const APP_ORIGIN = process.env.APP_ORIGIN?.replace(/\/+$/, "");
const IDLE_TIMEOUT_MS = 30 * 60 * 1000;
const ABSOLUTE_TIMEOUT_MS = 8 * 60 * 60 * 1000;
const LOGIN_WINDOW_MS = 5 * 60 * 1000;
const LOGIN_ATTEMPT_LIMIT = 8;
const COOKIE_NAME = "dag_session";
const COOKIE_SECURE = process.env.COOKIE_SECURE === "true"
  || (process.env.COOKIE_SECURE !== "false" && process.env.NODE_ENV === "production");
const __dirname = path.dirname(fileURLToPath(import.meta.url));

app.disable("x-powered-by");
app.use(express.json({ limit: "16kb", strict: true }));
app.use((req, res, next) => {
  res.setHeader("X-Content-Type-Options", "nosniff");
  res.setHeader("Referrer-Policy", "no-referrer");
  res.setHeader("X-Frame-Options", "DENY");
  res.setHeader("Permissions-Policy", "camera=(), microphone=(), geolocation=()");
  res.setHeader("Content-Security-Policy", "default-src 'self'; connect-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; script-src 'self'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'");
  next();
});

function cookieValue(req, name) {
  const prefix = `${name}=`;
  const entry = (req.headers.cookie || "").split(";").map((part) => part.trim())
    .find((part) => part.startsWith(prefix));
  if (!entry) return undefined;
  try {
    return decodeURIComponent(entry.slice(prefix.length));
  } catch (error) {
    if (error instanceof URIError) return undefined;
    throw error;
  }
}

function setSessionCookie(res, id) {
  const secure = COOKIE_SECURE ? "; Secure" : "";
  res.setHeader("Set-Cookie", `${COOKIE_NAME}=${encodeURIComponent(id)}; Path=/bff; HttpOnly; SameSite=Strict; Max-Age=1800${secure}`);
}

function clearSessionCookie(res) {
  const secure = COOKIE_SECURE ? "; Secure" : "";
  res.setHeader("Set-Cookie", `${COOKIE_NAME}=; Path=/bff; HttpOnly; SameSite=Strict; Max-Age=0${secure}`);
}

function sameOrigin(req, res, next) {
  const origin = req.get("origin");
  const host = req.get("host");
  try {
    const requestOrigin = origin ? new URL(origin).origin : undefined;
    if (!requestOrigin || (APP_ORIGIN ? requestOrigin !== APP_ORIGIN : !host || new URL(requestOrigin).host !== host)) {
      return res.status(403).json({ detail: "Cross-origin request rejected." });
    }
  } catch {
    return res.status(403).json({ detail: "Cross-origin request rejected." });
  }
  return next();
}

function sessionForRequest(req) {
  const id = cookieValue(req, COOKIE_NAME);
  const session = id ? sessions.get(id) : undefined;
  if (!session) return undefined;
  const now = Date.now();
  if (now - session.lastSeenAt > IDLE_TIMEOUT_MS || now - session.createdAt > ABSOLUTE_TIMEOUT_MS) {
    sessions.delete(id);
    return undefined;
  }
  session.lastSeenAt = now;
  return session;
}

const sessionCleanup = setInterval(() => {
  const now = Date.now();
  for (const [id, session] of sessions) {
    if (now - session.lastSeenAt > IDLE_TIMEOUT_MS || now - session.createdAt > ABSOLUTE_TIMEOUT_MS) {
      sessions.delete(id);
    }
  }
  for (const [ip, attempts] of loginAttempts) {
    if (now - attempts.startedAt > LOGIN_WINDOW_MS) loginAttempts.delete(ip);
  }
}, 60_000);
sessionCleanup.unref();

function allowLoginAttempt(ip) {
  const now = Date.now();
  const attempts = loginAttempts.get(ip);
  if (!attempts || now - attempts.startedAt > LOGIN_WINDOW_MS) {
    loginAttempts.set(ip, { startedAt: now, count: 1 });
    return true;
  }
  if (attempts.count >= LOGIN_ATTEMPT_LIMIT) return false;
  attempts.count += 1;
  return true;
}

app.get("/bff/health", (_req, res) => res.json({ status: "healthy" }));

app.post("/bff/auth/login", sameOrigin, async (req, res) => {
  const ip = req.ip || "unknown";
  if (!allowLoginAttempt(ip)) {
    return res.status(429).json({ detail: "Too many sign-in attempts. Try again later." });
  }
  const { username, password } = req.body || {};
  if (typeof username !== "string" || typeof password !== "string"
      || username.trim() !== username || username.length < 1 || username.length > 255
      || username.includes(":") || password.length < 1 || password.length > 4096) {
    return res.status(400).json({ detail: "Username or password is invalid." });
  }

  const authorization = `Basic ${Buffer.from(`${username}:${password}`, "utf8").toString("base64")}`;
  let upstream;
  try {
    upstream = await fetch(`${API_URL}/auth/session`, {
      headers: { Authorization: authorization, Accept: "application/json" },
      signal: AbortSignal.timeout(15000),
    });
  } catch {
    return res.status(503).json({ detail: "Authentication service is unavailable." });
  }
  if (upstream.status === 401 || upstream.status === 403) {
    return res.status(401).json({ detail: "Sign-in failed. Check your credentials and role." });
  }
  if (!upstream.ok) {
    return res.status(upstream.status >= 500 ? upstream.status : 502)
      .json({ detail: "Authentication service could not verify this account." });
  }

  let identity;
  try {
    identity = await upstream.json();
  } catch {
    return res.status(502).json({ detail: "Authentication service returned invalid identity data." });
  }
  if (!identity || identity.username !== username
      || !["Admin", "Operator", "Viewer"].includes(identity.role)
      || !identity.capabilities || typeof identity.capabilities.read !== "boolean") {
    return res.status(502).json({ detail: "Authentication service returned invalid identity data." });
  }

  for (const [id, session] of sessions) {
    if (session.username === username) sessions.delete(id);
  }
  const id = randomBytes(32).toString("base64url");
  const now = Date.now();
  sessions.set(id, {
    username,
    role: identity.role,
    capabilities: identity.capabilities,
    authorization,
    createdAt: now,
    lastSeenAt: now,
  });
  loginAttempts.delete(ip);
  setSessionCookie(res, id);
  res.setHeader("Cache-Control", "no-store");
  return res.json({
    username,
    role: identity.role,
    capabilities: identity.capabilities,
    expires_in_seconds: IDLE_TIMEOUT_MS / 1000,
  });
});

app.get("/bff/auth/session", (req, res) => {
  const id = cookieValue(req, COOKIE_NAME);
  const session = sessionForRequest(req);
  res.setHeader("Cache-Control", "no-store");
  if (!session) {
    clearSessionCookie(res);
    return res.status(401).json({ detail: "Sign-in required." });
  }
  setSessionCookie(res, id);
  return res.json({
    username: session.username,
    role: session.role,
    capabilities: session.capabilities,
    expires_in_seconds: Math.max(0, Math.floor((IDLE_TIMEOUT_MS - (Date.now() - session.lastSeenAt)) / 1000)),
  });
});

app.post("/bff/auth/logout", sameOrigin, (req, res) => {
  const id = cookieValue(req, COOKIE_NAME);
  if (id) sessions.delete(id);
  clearSessionCookie(res);
  res.setHeader("Cache-Control", "no-store");
  return res.status(204).end();
});

app.use("/bff/api", (req, res, next) => req.method === "POST" ? sameOrigin(req, res, next) : next());

app.use("/bff/api", async (req, res) => {
  const id = cookieValue(req, COOKIE_NAME);
  const session = sessionForRequest(req);
  res.setHeader("Cache-Control", "no-store");
  if (!session) {
    clearSessionCookie(res);
    return res.status(401).json({ detail: "Sign-in required." });
  }
  setSessionCookie(res, id);

  const targetUrl = new URL(req.originalUrl, `http://${req.get("host")}`);
  const apiPath = targetUrl.pathname.slice("/bff/api".length) || "/";
  if (!isAllowedProxyRequest(req.method, apiPath)) {
    return res.status(404).json({ detail: "This dashboard endpoint is not available." });
  }
  if (req.method === "POST" && !req.is("application/json")) {
    return res.status(415).json({ detail: "JSON request bodies are required." });
  }

  const headers = { Authorization: session.authorization, Accept: "application/json" };
  const options = {
    method: req.method,
    headers,
    signal: AbortSignal.timeout(30000),
  };
  if (req.method === "POST") {
    headers["Content-Type"] = "application/json";
    options.body = JSON.stringify(req.body);
  }

  let upstream;
  try {
    upstream = await fetch(`${API_URL}${apiPath}${targetUrl.search}`, options);
  } catch {
    return res.status(503).json({ detail: "Registry API is unavailable." });
  }
  if (upstream.status === 401) {
    const id = cookieValue(req, COOKIE_NAME);
    if (id) sessions.delete(id);
    clearSessionCookie(res);
  }
  res.status(upstream.status);
  const contentType = upstream.headers.get("content-type");
  if (contentType) res.setHeader("Content-Type", contentType);
  return res.send(await upstream.text());
});

const distPath = path.resolve(__dirname, "../dist");
app.use(express.static(distPath, { index: false, etag: true, maxAge: "1h" }));
app.get("*", (req, res, next) => {
  if (req.path.startsWith("/bff/")) return next();
  return res.sendFile(path.join(distPath, "index.html"), (error) => {
    if (error) next(error);
  });
});

app.use((error, _req, res, _next) => {
  if (error?.type === "entity.too.large") {
    return res.status(413).json({ detail: "Request body is too large." });
  }
  if (error instanceof SyntaxError && "body" in error) {
    return res.status(400).json({ detail: "Malformed JSON request body." });
  }
  return res.status(500).json({ detail: "Dashboard request failed." });
});

export { app };
