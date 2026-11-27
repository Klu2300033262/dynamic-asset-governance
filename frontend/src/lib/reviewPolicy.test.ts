import { describe, expect, it } from "vitest";
import { approvalBlockReason, canApproveReview, canAssignReview, canRejectReview } from "./reviewPolicy";
import type { Review } from "./types";

function review(review_type: string, status = "OPEN"): Review {
  return {
    review_id: 1,
    review_type,
    source_id: 7,
    status,
    severity: "WARNING",
    evidence: {},
    evidence_fingerprint: "fingerprint",
    created_by: "operator",
    created_at: "2026-01-01T00:00:00Z",
    updated_at: "2026-01-01T00:00:00Z",
  };
}

describe("review action policy", () => {
  it("never enables ambiguous activation approval in the dashboard", () => {
    const ambiguous = review("AMBIGUOUS_ACTIVATION");
    expect(canApproveReview("Admin", ambiguous)).toBe(false);
    expect(approvalBlockReason(ambiguous)).toContain("ambiguous activation");
  });

  it("enables approval only for active reconciliation reviews and admins", () => {
    expect(canApproveReview("Admin", review("RECONCILIATION"))).toBe(true);
    expect(canApproveReview("Operator", review("RECONCILIATION"))).toBe(false);
    expect(canApproveReview("Admin", review("RECONCILIATION", "APPROVED"))).toBe(false);
    for (const type of ["HISTORICAL_RUN", "REPAIR_APPROVAL", "DEPENDENCY_FAILURE", "ALERT", "REGISTRATION_CONFLICT"]) {
      expect(canApproveReview("Admin", review(type))).toBe(false);
    }
  });

  it("keeps assignment and rejection bounded by role and open state", () => {
    const open = review("ALERT");
    expect(canAssignReview("Operator", open)).toBe(true);
    expect(canAssignReview("Viewer", open)).toBe(false);
    expect(canRejectReview("Admin", open)).toBe(true);
    expect(canRejectReview("Operator", open)).toBe(false);
    expect(canAssignReview("Admin", review("ALERT", "RESOLVED"))).toBe(false);
  });
});
