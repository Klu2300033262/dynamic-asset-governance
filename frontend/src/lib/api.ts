export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
  ) {
    super(message);
    this.name = "ApiError";
  }
}

async function requestJson<T>(url: string, init?: RequestInit): Promise<T> {
  const response = await fetch(url, {
    ...init,
    credentials: "same-origin",
    cache: "no-store",
    headers: {
      Accept: "application/json",
      ...(init?.body ? { "Content-Type": "application/json" } : {}),
      ...init?.headers,
    },
  });
  const text = response.status === 204 ? "" : await response.text();
  let payload: unknown;
  if (text) {
    try {
      payload = JSON.parse(text);
    } catch {
      if (response.ok) throw new ApiError("The server returned invalid JSON.", 502);
    }
  }
  if (!response.ok) {
    if (response.status === 401 && url.startsWith("/bff/api/")) {
      window.dispatchEvent(new Event("dashboard-session-expired"));
    }
    const detail = payload && typeof payload === "object" && "detail" in payload
      ? String(payload.detail)
      : `Request failed with status ${response.status}.`;
    throw new ApiError(detail, response.status);
  }
  return payload as T;
}

export function getBff<T>(path: string): Promise<T> {
  return requestJson<T>(path);
}

export function getApi<T>(path: string): Promise<T> {
  return requestJson<T>(`/bff/api${path}`);
}

export function postApi<T>(path: string, body: unknown): Promise<T> {
  return requestJson<T>(`/bff/api${path}`, {
    method: "POST",
    body: JSON.stringify(body),
  });
}

export function postBff<T>(path: string, body?: unknown): Promise<T> {
  return requestJson<T>(path, {
    method: "POST",
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
}
