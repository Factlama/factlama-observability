/**
 * ADR-024 Phase 5: renders one claim's captured investigation content
 * (claim text, per-attempt evidence sent/cited, final evidence IDs,
 * caller citations), each field's own `ContentAvailability` rendered
 * truthfully via `contentAvailabilityLabel()` -- never a blank field, and
 * never the real value unless status is `PRESENT`. This is the ADR's own
 * requirement: "must distinguish a known empty set from content not
 * captured, redacted, expired/deleted, pending capture or temporarily
 * unavailable."
 *
 * Mounted only when a user explicitly expands a claim row
 * (`EvaluationDetailPage.tsx`'s own toggle) -- nothing here fetches until
 * this component exists, which is what keeps this content "not fetched
 * automatically" (ADR-024 acceptance evidence #6) without any change to
 * the shared, fetch-on-mount `useQuery` hook.
 *
 * Denial rendering is deliberately generic and uniform: a `404` (no
 * content-read permission, wrong scope, nothing captured, or expired --
 * Reliability's own single uniform code carries all the way through the
 * relay) and a `503` (the relay's own dependency failure) are the only
 * two states this panel distinguishes, and neither ever reveals *why*
 * beyond that distinction.
 *
 * Content-safety rules enforced throughout (ADR-024 acceptance evidence
 * #6): no `dangerouslySetInnerHTML` anywhere -- every value below is a
 * plain React text child, escaped by React's own default; no
 * `console.*`/analytics call in this file ever receives a content value;
 * nothing here is written to `localStorage`/`sessionStorage` (unlike
 * `apiConfig.tsx`'s own, unrelated use of storage for the base URL/API
 * key) -- content lives only in `useQuery`'s in-memory state, discarded
 * when this component unmounts on collapse; `evidence.source_uri` renders
 * as a plain `<a>` with `rel="noopener noreferrer"` only when its scheme is
 * `http(s)` (`isSafeSourceUri`) -- any other scheme (`file:`, `javascript:`,
 * `data:`, ...) renders as inert text instead, never a clickable link.
 * Rendering an anchor triggers no network request by itself regardless.
 */

import type { ReactNode } from "react";

import { getClaimInteractionSnapshot } from "../api/client";
import { ApiError } from "../api/errors";
import type {
  AttemptSnapshot,
  CallerCitationSnapshotItem,
  ContentAvailability,
  EvidenceSnapshotItem,
  InteractionSnapshot,
  SnapshotLocator,
} from "../api/types";
import { useApiConfig } from "../lib/apiConfig";
import { contentAvailabilityLabel } from "../lib/contentAvailabilityLabel";
import { useQuery } from "../lib/useQuery";

// Review finding: `rel="noopener noreferrer"` restricts window-opener
// behavior, not URL scheme -- a supplied `file:///etc/passwd` (or
// `javascript:`/`data:`) would still render as a normal clickable link.
// Only an explicitly approved scheme is ever rendered as an `<a>`.
const SAFE_SOURCE_URI_SCHEMES = new Set(["http:", "https:"]);

function isSafeSourceUri(uri: string): boolean {
  try {
    return SAFE_SOURCE_URI_SCHEMES.has(new URL(uri).protocol);
  } catch {
    return false;
  }
}

function SourceLink({ uri }: { uri: string }) {
  if (!isSafeSourceUri(uri)) {
    return <span>{uri}</span>;
  }
  return (
    <a href={uri} target="_blank" rel="noopener noreferrer">
      source
    </a>
  );
}

// Review finding: a `locator` with only e.g. `json_path` set rendered
// blank, since only `page`/`section` were ever displayed -- every
// `Locator` field must be shown when present, not a fixed subset. Each
// field's own value is its own text node (not concatenated into one
// labeled string) so a consumer can find/assert on the raw value alone.
function locatorFields(
  locator: SnapshotLocator,
): Array<{ label: string; value: string }> {
  const fields: Array<{ label: string; value: string }> = [];
  if (locator.page != null) fields.push({ label: "page", value: String(locator.page) });
  if (locator.paragraph != null) {
    fields.push({ label: "paragraph", value: String(locator.paragraph) });
  }
  if (locator.section) fields.push({ label: "section", value: locator.section });
  if (locator.character_range) {
    fields.push({
      label: "chars",
      value: `${locator.character_range[0]}-${locator.character_range[1]}`,
    });
  }
  if (locator.line_range) {
    fields.push({ label: "lines", value: `${locator.line_range[0]}-${locator.line_range[1]}` });
  }
  if (locator.timestamp) fields.push({ label: "timestamp", value: locator.timestamp });
  if (locator.json_path) fields.push({ label: "path", value: locator.json_path });
  return fields;
}

function LocatorFields({ locator }: { locator: SnapshotLocator }) {
  const fields = locatorFields(locator);
  return (
    <>
      {fields.map((field, index) => (
        <span key={field.label}>
          {index > 0 ? ", " : ""}
          {field.label}: <span>{field.value}</span>
        </span>
      ))}
    </>
  );
}

function AvailabilityValue({
  status,
  children,
}: {
  status: ContentAvailability;
  children: ReactNode;
}) {
  if (status !== "PRESENT") {
    return <span className="content-unavailable">{contentAvailabilityLabel(status)}</span>;
  }
  return <>{children}</>;
}

function EvidenceSentItem({ item }: { item: EvidenceSnapshotItem }) {
  return (
    <li>
      <code>{item.evidence_id}</code>:{" "}
      <AvailabilityValue status={item.status}>
        {item.evidence?.content != null && <span>{item.evidence.content}</span>}
        {item.evidence?.content == null && item.evidence?.reference && (
          <span>reference: {item.evidence.reference.document_id}</span>
        )}
        {item.evidence?.source_uri && (
          <>
            {" ("}
            <SourceLink uri={item.evidence.source_uri} />
            {")"}
          </>
        )}
      </AvailabilityValue>
    </li>
  );
}

function AttemptSection({ attempt }: { attempt: AttemptSnapshot }) {
  return (
    <li>
      <p>
        Attempt <code>{attempt.attempt_id}</code>:{" "}
        {attempt.verdict ? <span>{attempt.verdict}</span> : <span>error: {attempt.error ?? "unknown"}</span>}
        {attempt.rationale_code ? ` (${attempt.rationale_code})` : ""}
      </p>
      <div>
        <h5>Evidence sent</h5>
        <AvailabilityValue status={attempt.evidence_sent_status}>
          {attempt.evidence_sent && attempt.evidence_sent.length > 0 ? (
            <ul>
              {attempt.evidence_sent.map((item) => (
                <EvidenceSentItem key={item.evidence_id} item={item} />
              ))}
            </ul>
          ) : (
            <p role="status">No evidence was sent for this attempt.</p>
          )}
        </AvailabilityValue>
      </div>
      <div>
        <h5>Evidence cited</h5>
        <AvailabilityValue status={attempt.evidence_cited_status}>
          {attempt.evidence_cited_ids && attempt.evidence_cited_ids.length > 0 ? (
            <ul>
              {attempt.evidence_cited_ids.map((id) => (
                <li key={id}>
                  <code>{id}</code>
                </li>
              ))}
            </ul>
          ) : (
            <p role="status">No evidence was cited for this attempt.</p>
          )}
        </AvailabilityValue>
      </div>
    </li>
  );
}

function CitationItem({ citation }: { citation: CallerCitationSnapshotItem }) {
  return (
    <li>
      <code>{citation.citation_id}</code> &rarr; evidence <code>{citation.evidence_id}</code>
      {citation.claim_id ? ` (claim ${citation.claim_id})` : ""}:{" "}
      <AvailabilityValue status={citation.locator_status}>
        {citation.locator ? <LocatorFields locator={citation.locator} /> : null}
      </AvailabilityValue>
    </li>
  );
}

function SnapshotContent({ snapshot }: { snapshot: InteractionSnapshot }) {
  return (
    <div className="claim-interaction-snapshot">
      <section aria-label="Claim text">
        <h4>Claim text</h4>
        <AvailabilityValue status={snapshot.claim_text_status}>
          <p>{snapshot.claim_text}</p>
        </AvailabilityValue>
      </section>
      <section aria-label="Attempts">
        <h4>Attempts</h4>
        {snapshot.attempts.length === 0 ? (
          <p role="status">No attempts were captured.</p>
        ) : (
          <ul>
            {snapshot.attempts.map((attempt) => (
              <AttemptSection key={attempt.attempt_id} attempt={attempt} />
            ))}
          </ul>
        )}
      </section>
      <section aria-label="Final evidence">
        <h4>Final evidence</h4>
        <AvailabilityValue status={snapshot.final_evidence_ids_status}>
          {snapshot.final_evidence_ids && snapshot.final_evidence_ids.length > 0 ? (
            <ul>
              {snapshot.final_evidence_ids.map((id) => (
                <li key={id}>
                  <code>{id}</code>
                </li>
              ))}
            </ul>
          ) : (
            <p role="status">No final evidence was recorded.</p>
          )}
        </AvailabilityValue>
      </section>
      <section aria-label="Caller citations">
        <h4>Caller citations</h4>
        <AvailabilityValue status={snapshot.caller_citations_status}>
          {snapshot.caller_citations && snapshot.caller_citations.length > 0 ? (
            <ul>
              {snapshot.caller_citations.map((citation) => (
                <CitationItem key={citation.citation_id} citation={citation} />
              ))}
            </ul>
          ) : (
            <p role="status">No citations were supplied.</p>
          )}
        </AvailabilityValue>
      </section>
    </div>
  );
}

function messageForDenial(error: Error): string {
  if (error instanceof ApiError && error.kind === "not_found") {
    return "Investigation content is not available for this claim.";
  }
  return "Investigation content is temporarily unavailable -- try again.";
}

export function ClaimInteractionPanel({
  evaluationId,
  claimId,
}: {
  evaluationId: string;
  claimId: string;
}) {
  const { baseUrl, apiKey } = useApiConfig();
  const state = useQuery(
    (signal) => getClaimInteractionSnapshot({ baseUrl, apiKey }, evaluationId, claimId, signal),
    [baseUrl, apiKey, evaluationId, claimId],
  );

  if (state.status === "loading") {
    return <p role="status">Loading investigation content…</p>;
  }
  if (state.status === "error") {
    return (
      <p role="alert" className="claim-interaction-denied">
        {messageForDenial(state.error)}
      </p>
    );
  }
  return <SnapshotContent snapshot={state.data} />;
}
