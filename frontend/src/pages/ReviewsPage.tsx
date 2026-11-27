import { useMemo, useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ArrowDownToLine, Check, LockKeyhole, UserRoundCheck, X } from "lucide-react";
import { EvidenceGraph } from "../components/EvidenceGraph";
import { Badge, EmptyState, ErrorState, PageTitle, Panel, RelativeTimestamp, StatusText } from "../components/ui";
import { postApi } from "../lib/api";
import { useAuth } from "../lib/auth";
import { buildReviewHistoryGraph } from "../lib/graphBuilders";
import { useApiQuery } from "../lib/queries";
import { approvalBlockReason, canApproveReview, canAssignReview, canRejectReview } from "../lib/reviewPolicy";
import type { Review, ReviewHistory } from "../lib/types";

export function ReviewsPage() {
  const { session } = useAuth();
  const queryClient = useQueryClient();
  const [selectedId, setSelectedId] = useState<number | null>(null);
  const [assignmentReason, setAssignmentReason] = useState("");
  const [decisionReason, setDecisionReason] = useState("");
  const [actionError, setActionError] = useState<string | null>(null);

  const reviewsQuery = useApiQuery<Review[]>(["reviews"], "/governance/reviews?limit=500");
  const listedSelection = reviewsQuery.data?.find((review) => review.review_id === selectedId);
  const detailQuery = useApiQuery<Review>(
    ["review-detail", selectedId],
    `/governance/reviews/${selectedId || 0}`,
    selectedId !== null,
  );
  const selected = detailQuery.data || listedSelection;
  const historyQuery = useApiQuery<ReviewHistory[]>(
    ["review-history", selectedId],
    `/governance/reviews/${selectedId || 0}/history`,
    selectedId !== null,
  );
  const graph = useMemo(
    () => buildReviewHistoryGraph(selected, historyQuery.data || []),
    [selected, historyQuery.data],
  );

  const refreshReviewData = async () => {
    await Promise.all([
      queryClient.invalidateQueries({ queryKey: ["reviews"] }),
      queryClient.invalidateQueries({ queryKey: ["review-detail", selectedId] }),
      queryClient.invalidateQueries({ queryKey: ["review-history", selectedId] }),
    ]);
  };
  const assign = useMutation({
    mutationFn: (input: { reviewId: number; reason: string }) => postApi(
      `/governance/reviews/${input.reviewId}/assign`,
      { assigned_to: session?.username, reason: input.reason },
    ),
    onSuccess: refreshReviewData,
    onError: (error) => setActionError(error instanceof Error ? error.message : "Assignment was rejected."),
  });
  const decide = useMutation({
    mutationFn: (input: { reviewId: number; decision: "APPROVED" | "REJECTED"; reason: string }) => postApi(
      `/governance/reviews/${input.reviewId}/decisions`,
      { decision: input.decision, reason: input.reason },
    ),
    onSuccess: refreshReviewData,
    onError: (error) => setActionError(error instanceof Error ? error.message : "Decision was rejected."),
  });

  const openCount = reviewsQuery.data?.filter((review) => review.status === "OPEN").length;
  const inReviewCount = reviewsQuery.data?.filter((review) => review.status === "IN_REVIEW").length;

  function submitDecision(decision: "APPROVED" | "REJECTED") {
    if (!selected || !decisionReason.trim()) return;
    setActionError(null);
    decide.mutate({ reviewId: selected.review_id, decision, reason: decisionReason.trim() });
    setDecisionReason("");
  }

  return (
    <>
      <PageTitle
        eyebrow="Governance / Reviews"
        title="Governance review queue"
        description="Inspect automatic reviews, server-owned evidence, assignments, and immutable decision history."
        actions={<Badge tone="neutral">{reviewsQuery.data?.length ?? "—"} review records</Badge>}
      />
      {reviewsQuery.isError ? <ErrorState error={reviewsQuery.error} retry={() => void reviewsQuery.refetch()} /> : null}
      {detailQuery.isError ? <ErrorState error={detailQuery.error} retry={() => void detailQuery.refetch()} /> : null}
      <div className="metrics-grid metrics-grid-three">
        <div className="metric-card"><p className="muted">Open</p><p className="metric-value">{openCount ?? "—"}</p><p className="metric-detail">OPEN review records</p></div>
        <div className="metric-card"><p className="muted">In review</p><p className="metric-value">{inReviewCount ?? "—"}</p><p className="metric-detail">Assigned review records</p></div>
        <div className="metric-card"><p className="muted">Protected approvals</p><p className="metric-value">Active</p><p className="metric-detail">Existing authoritative safeguards remain active</p></div>
      </div>
      <div className="content-grid content-grid-reviews">
        <Panel title="Review queue" subtitle="Select a review to load its persisted evidence and audit history.">
          {!reviewsQuery.data?.length ? (
            reviewsQuery.isError
              ? <p className="muted">Review queue is unavailable.</p>
              : <EmptyState title="No reviews returned" detail="The authenticated governance API returned no review records." />
          ) : (
            <div className="review-list">
              {reviewsQuery.data.map((review) => (
                <button
                  type="button"
                  className={`review-list-item${selectedId === review.review_id ? " review-list-item-active" : ""}`}
                  key={review.review_id}
                  onClick={() => {
                    setSelectedId(review.review_id);
                    setActionError(null);
                  }}
                >
                  <span className="review-item-top"><strong>#{review.review_id} · {review.review_type.replaceAll("_", " ")}</strong><StatusText value={review.status} /></span>
                  <span>{review.asset_name || review.dag_id || `Source #${review.source_id}`}</span>
                  <span className="review-item-bottom"><StatusText value={review.severity} /><RelativeTimestamp value={review.updated_at} /></span>
                </button>
              ))}
            </div>
          )}
        </Panel>
        <div className="review-detail-column">
          <Panel title={selected ? `Review #${selected.review_id}` : "Review detail"} subtitle={selected ? `${selected.review_type} · source ${selected.source_id}` : "Choose a queue item to inspect its evidence."}>
            {!selected ? <EmptyState title="No review selected" detail="Evidence and decision controls are loaded for a specific review only." /> : (
              <>
                <div className="detail-grid review-metadata">
                  <span>Status</span><span><StatusText value={selected.status} /></span>
                  <span>Severity</span><span><StatusText value={selected.severity} /></span>
                  <span>Created by</span><span>{selected.created_by}</span>
                  <span>Assigned to</span><span>{selected.assigned_to || "Unassigned"}</span>
                  <span>Created</span><span><RelativeTimestamp value={selected.created_at} /></span>
                  <span>Evidence fingerprint</span><span className="mono wrap-anywhere">{selected.evidence_fingerprint}</span>
                </div>
                <details className="evidence-json" open>
                  <summary>Server-owned source evidence</summary>
                  <pre>{JSON.stringify(selected.evidence, null, 2)}</pre>
                </details>
                {historyQuery.isError ? <ErrorState error={historyQuery.error} retry={() => void historyQuery.refetch()} /> : null}
                {historyQuery.data ? (
                  <div className="history-list" aria-label="Review decision history">
                    {historyQuery.data.map((entry) => (
                      <div className="history-entry" key={entry.history_id}>
                        <span className="history-dot" aria-hidden="true" />
                        <div><strong>{entry.action}</strong><span>{entry.actor} · {entry.reason}</span><small><RelativeTimestamp value={entry.recorded_at} /></small></div>
                      </div>
                    ))}
                    {!historyQuery.data.length ? <p className="muted">No history entries returned for this review.</p> : null}
                  </div>
                ) : null}
                {session ? (
                  <div className="review-actions">
                    {canAssignReview(session.role, selected) ? (
                      <form
                        className="action-form"
                        onSubmit={(event) => {
                          event.preventDefault();
                          if (assignmentReason.trim()) assign.mutate({ reviewId: selected.review_id, reason: assignmentReason.trim() });
                        }}
                      >
                        <label htmlFor="assignment-reason">Assignment audit reason</label>
                        <div className="inline-input-action">
                          <input id="assignment-reason" value={assignmentReason} maxLength={4000} onChange={(event) => setAssignmentReason(event.target.value)} placeholder="Why are you taking this review?" required />
                          <button className="button button-secondary" disabled={!assignmentReason.trim() || assign.isPending}>
                            <UserRoundCheck size={15} /> Assign to me
                          </button>
                        </div>
                      </form>
                    ) : null}
                    <div className="decision-controls">
                      <label htmlFor="decision-reason">Decision evidence / reason (required)</label>
                      <textarea id="decision-reason" value={decisionReason} maxLength={4000} onChange={(event) => setDecisionReason(event.target.value)} placeholder="Record the decision rationale." />
                      <div className="inline-actions">
                        <button
                          className="button button-primary"
                          disabled={!canApproveReview(session.role, selected) || !decisionReason.trim() || decide.isPending}
                          title={approvalBlockReason(selected)}
                          onClick={() => submitDecision("APPROVED")}
                        >
                          <Check size={15} /> Approve (guarded)
                        </button>
                        <button
                          className="button button-danger"
                          disabled={!canRejectReview(session.role, selected) || !decisionReason.trim() || decide.isPending}
                          onClick={() => submitDecision("REJECTED")}
                        >
                          <X size={15} /> Reject
                        </button>
                      </div>
                      {!canApproveReview(session.role, selected) ? (
                        <p className="protected-note"><LockKeyhole size={15} /> {approvalBlockReason(selected)}</p>
                      ) : (
                        <p className="protected-note"><LockKeyhole size={15} /> Approval is limited to current RECONCILIATION reviews. The API revalidates the evidence when deciding.</p>
                      )}
                    </div>
                  </div>
                ) : null}
                {actionError ? <div className="notice notice-danger" role="alert">{actionError}</div> : null}
                {assign.isPending || decide.isPending ? <p className="muted">Saving a server-validated decision…</p> : null}
              </>
            )}
          </Panel>
          <Panel title="Decision history diagram" subtitle="Timeline nodes and edges are built from the selected review and its immutable history rows.">
            <EvidenceGraph title="Review decision history" nodes={graph.nodes} edges={graph.edges} />
          </Panel>
        </div>
      </div>
      <p className="source-note"><ArrowDownToLine size={14} /> Review decisions never trigger repairs or bypass historical disposition controls. Ambiguous activation approvals are disabled in this interface and remain protected by the backend.</p>
    </>
  );
}
