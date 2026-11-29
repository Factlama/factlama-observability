/**
 * Maps the dashboard's bounded status/verdict/state enums (see
 * `api/types.ts`: `ResultStatus`, `OverallVerdict`, `SpanStatus`,
 * `EvaluationState`, `EvaluationLinkState`, `ClaimFindingStatus`,
 * `QualificationStatusOrMixed`) to a small fixed set of visual tones.
 *
 * Purely cosmetic -- consumers attach the result as a `data-tone`
 * attribute on the element that already renders the raw enum text
 * verbatim (never a wrapper around it), so the rendered text stays
 * exactly what it was and only an attribute is added.
 */

export type StatusTone = "good" | "warning" | "critical" | "neutral";

const GOOD = new Set(["COMPLETED", "PASS", "OK", "AVAILABLE", "SUPPORTED", "QUALIFIED"]);
const WARNING = new Set([
  "PARTIAL",
  "PENDING",
  "ABSTAINED",
  "ABSTAIN",
  "UNSUPPORTED",
  "INSUFFICIENT_EVIDENCE",
  "PROVISIONAL",
  "MIXED",
  "DISPUTED",
]);
const CRITICAL = new Set(["FAILED", "FAIL", "ERROR", "CONTRADICTED", "RECONCILIATION_EXPIRED", "UNQUALIFIED"]);

export function statusTone(value: string | null | undefined): StatusTone {
  if (!value) return "neutral";
  if (GOOD.has(value)) return "good";
  if (WARNING.has(value)) return "warning";
  if (CRITICAL.has(value)) return "critical";
  return "neutral";
}
