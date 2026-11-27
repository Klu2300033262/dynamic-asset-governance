import type { Role, Review } from "./types";

const ACTIVE_REVIEW_STATES = new Set(["OPEN", "IN_REVIEW"]);

export function canAssignReview(role: Role, review: Review) {
  return role !== "Viewer" && ACTIVE_REVIEW_STATES.has(review.status);
}

export function canRejectReview(role: Role, review: Review) {
  return role === "Admin" && ACTIVE_REVIEW_STATES.has(review.status);
}

export function canApproveReview(role: Role, review: Review) {
  return role === "Admin"
    && review.review_type === "RECONCILIATION"
    && ACTIVE_REVIEW_STATES.has(review.status);
}

export function approvalBlockReason(review: Review) {
  if (review.review_type === "AMBIGUOUS_ACTIVATION") {
    return "Approval is disabled: ambiguous activation evidence is not safely approvable.";
  }
  if (review.review_type !== "RECONCILIATION") {
    return "Approval remains protected by the existing authoritative-evidence safeguards.";
  }
  return "The API revalidates the latest finding, evidence fingerprint, and freshness at decision time.";
}
