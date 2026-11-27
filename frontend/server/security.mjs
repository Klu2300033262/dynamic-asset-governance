const GET_ROUTES = [
  /^\/assets$/,
  /^\/assets\/[^/]+$/,
  /^\/assets\/[^/]+\/(?:events|lineage|dependencies|triggers|versions|version-integrity)$/,
  /^\/assets\/[^/]+\/versions\/\d+$/,
  /^\/assets\/[^/]+\/version-gaps\/\d+\/assessments$/,
  /^\/events$/,
  /^\/lineage$/,
  /^\/discovery\/static$/,
  /^\/airflow\/dags$/,
  /^\/airflow\/dags\/[^/]+\/runs$/,
  /^\/registry\/reconciliations(?:\/recent)?$/,
  /^\/scheduler\/reconciliation-findings(?:\/recent)?$/,
  /^\/monitoring\/(?:health|observations|alerts)(?:\/\d+\/history)?$/,
  /^\/governance\/reviews(?:\/\d+(?:\/history)?)?$/,
  /^\/repairs(?:\/\d+(?:\/history)?)?$/,
  /^\/triggers$/,
  /^\/triggers\/\d+$/,
  /^\/scheduling\/historical-runs$/,
];

const POST_ROUTES = [
  /^\/monitoring\/alerts\/\d+\/acknowledge$/,
  /^\/governance\/reviews\/\d+\/(?:assign|decisions)$/,
];

export function isAllowedProxyRequest(method, pathname) {
  const routes = method === "GET" ? GET_ROUTES : method === "POST" ? POST_ROUTES : [];
  return routes.some((route) => route.test(pathname));
}
