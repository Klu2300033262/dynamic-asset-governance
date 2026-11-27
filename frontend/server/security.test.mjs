import test from "node:test";
import assert from "node:assert/strict";
import { isAllowedProxyRequest } from "./security.mjs";

test("dashboard proxy allows only the intended read-only evidence routes", () => {
  assert.equal(isAllowedProxyRequest("GET", "/assets"), true);
  assert.equal(isAllowedProxyRequest("GET", "/airflow/dags/demo/runs"), true);
  assert.equal(isAllowedProxyRequest("GET", "/governance/reviews/12/history"), true);
  assert.equal(isAllowedProxyRequest("GET", "/repairs/3/history"), true);
  assert.equal(isAllowedProxyRequest("GET", "/assets"), true);
  assert.equal(isAllowedProxyRequest("GET", "/assets/iris.csv/lineage"), true);
  assert.equal(isAllowedProxyRequest("GET", "/assets/iris.csv/unlisted"), false);
});

test("dashboard proxy never exposes execution, registration, or historical mutation routes", () => {
  assert.equal(isAllowedProxyRequest("POST", "/repairs/execute"), false);
  assert.equal(isAllowedProxyRequest("POST", "/repairs/reconcile"), false);
  assert.equal(isAllowedProxyRequest("POST", "/assets"), false);
  assert.equal(isAllowedProxyRequest("POST", "/scheduling/historical-runs/dispositions"), false);
  assert.equal(isAllowedProxyRequest("POST", "/governance/reviews/12/decisions"), true);
  assert.equal(isAllowedProxyRequest("PUT", "/governance/operators/viewer"), false);
  assert.equal(isAllowedProxyRequest("DELETE", "/governance/reviews/12"), false);
});
