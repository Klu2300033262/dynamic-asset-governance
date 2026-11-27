import type { ReactNode } from "react";

export function PageTitle({
  eyebrow,
  title,
  description,
  actions,
}: {
  eyebrow: string;
  title: string;
  description: string;
  actions?: ReactNode;
}) {
  return (
    <header className="page-title">
      <div>
        <p className="eyebrow">{eyebrow}</p>
        <h1>{title}</h1>
        <p className="muted">{description}</p>
      </div>
      {actions ? <div className="page-actions">{actions}</div> : null}
    </header>
  );
}

export function Panel({
  title,
  subtitle,
  children,
  className = "",
}: {
  title: string;
  subtitle?: string;
  children: ReactNode;
  className?: string;
}) {
  return (
    <section className={`panel ${className}`}>
      <div className="panel-heading">
        <div>
          <h2>{title}</h2>
          {subtitle ? <p className="muted">{subtitle}</p> : null}
        </div>
      </div>
      {children}
    </section>
  );
}

export function MetricCard({
  label,
  value,
  detail,
  icon,
  loading = false,
}: {
  label: string;
  value: string | number;
  detail: string;
  icon: ReactNode;
  loading?: boolean;
}) {
  return (
    <article className="metric-card">
      <div className="metric-icon" aria-hidden="true">{icon}</div>
      <p className="muted">{label}</p>
      <p className="metric-value">{loading ? "…" : value}</p>
      <p className="metric-detail">{detail}</p>
    </article>
  );
}

export function Badge({ children, tone = "neutral" }: { children: ReactNode; tone?: string }) {
  return <span className={`badge badge-${tone.toLowerCase()}`}>{children}</span>;
}

export function EmptyState({ title, detail }: { title: string; detail: string }) {
  return (
    <div className="empty-state" role="status">
      <span className="empty-mark" aria-hidden="true">—</span>
      <strong>{title}</strong>
      <p>{detail}</p>
    </div>
  );
}

export function ErrorState({ error, retry }: { error: unknown; retry?: () => void }) {
  const message = error instanceof Error ? error.message : "The evidence source could not be loaded.";
  return (
    <div className="error-state" role="alert">
      <div>
        <strong>Evidence unavailable</strong>
        <p>{message}</p>
      </div>
      {retry ? <button className="button button-secondary" onClick={retry}>Retry</button> : null}
    </div>
  );
}

export function LoadingState({ label = "Loading current evidence…" }: { label?: string }) {
  return <div className="loading-state" role="status" aria-live="polite">{label}</div>;
}

export function StatusText({ value }: { value?: string | null }) {
  const tone = value?.toLowerCase().replace(/[^a-z0-9]+/g, "-") || "unknown";
  return <Badge tone={tone}>{value || "UNKNOWN"}</Badge>;
}

export function Value({ children }: { children: ReactNode }) {
  return children === null || children === undefined || children === ""
    ? <span className="muted">Not recorded</span>
    : <>{children}</>;
}

export function RelativeTimestamp({ value }: { value?: string | null }) {
  if (!value) return <span className="muted">Not recorded</span>;
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return <span>{value}</span>;
  return <time dateTime={date.toISOString()} title={date.toLocaleString()}>{date.toLocaleString()}</time>;
}
