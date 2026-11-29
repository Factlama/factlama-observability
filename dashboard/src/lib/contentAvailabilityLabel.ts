/**
 * ADR-024 Phase 5: a pure mapping from `ContentAvailability` to the
 * human-readable label `ClaimInteractionPanel.tsx` renders *instead of*
 * the (absent) value for every status except `PRESENT` -- mirrors
 * `statusTone.ts`'s own shape (a lookup, not a wrapper around the
 * rendered value). ADR-024's own requirement: "must distinguish a known
 * empty evidence/citation set from content not captured, redacted,
 * expired/deleted, pending capture or temporarily unavailable" -- each of
 * these reads distinctly, never collapsed into one generic "unavailable."
 */

import type { ContentAvailability } from "../api/types";

const LABELS: Record<ContentAvailability, string> = {
  PRESENT: "Present",
  NOT_CAPTURED: "Not captured",
  REDACTED: "Redacted",
  EXPIRED: "Expired",
  DELETED: "Deleted",
  PENDING_CAPTURE: "Pending capture",
  TEMPORARILY_UNAVAILABLE: "Temporarily unavailable",
};

export function contentAvailabilityLabel(status: ContentAvailability): string {
  return LABELS[status];
}
