/**
 * ADR-025 Phase 4 item 4: the governed log-message search, wired into the
 * metadata explorer.
 *
 * Every rule below is a requirement from ADR-025 Section 6 or
 * `docs/dashboard.md`, not a UX preference:
 *
 * - **Explicitly invoked.** Nothing is fetched on mount, on keystroke or
 *   on a filter change -- only on submit. A content search is an audited
 *   access, so it happens when a person asks for it and not before.
 *   `useQuery` (this dashboard's fetch-on-mount hook) is deliberately NOT
 *   used here for that reason; this panel owns its own `AbortController`.
 * - **Search text never leaves the body.** It is React state and a POST
 *   field. It is never put in the URL, never written to
 *   `localStorage`/`sessionStorage`, and never passed to a `console.*`
 *   call -- "never put it in a URL, cursor payload, analytics event or
 *   operational request log."
 * - **Messages render as inert text.** Every message is a plain React
 *   text child; there is no `dangerouslySetInnerHTML` in this file, and
 *   nothing here fetches a URL found inside a message or sends a message
 *   anywhere.
 * - **Five outcomes read differently**: a partial scan, a complete
 *   no-match result, capture disabled, access denial, and a dependency
 *   outage. The first two are successes and are distinguished from
 *   `scan.exhausted`; the last three come from `logContentFailure`.
 * - **Stale results are cleared, not left on screen.** A change of
 *   credentials, scope, window or service filter resets this panel to
 *   idle and aborts anything in flight, so a message read under one
 *   identity or scope can never still be displayed under another.
 * - **Trace navigation is preserved**, scoped exactly as the metadata
 *   table's own link is.
 *
 * The panel is rendered unconditionally (so the search box is always
 * available) but holds no content until a search runs, which is what
 * keeps "metadata exploration stays usable during a content-store
 * outage": a failing search shows a message inside this panel and leaves
 * the log table above it untouched.
 */

import { useEffect, useRef, useState } from "react";
import { Link } from "react-router-dom";

import { searchLogs, type LogListFilterValue } from "../api/client";
import type { LogSearchItem, LogSearchScan } from "../api/types";
import { contentAvailabilityLabel } from "../lib/contentAvailabilityLabel";
import { logContentFailure } from "../lib/logContentError";

/** `log_search_request.schema.json`'s own `search_text` maxLength. */
const SEARCH_TEXT_MAX_LENGTH = 256;

/** Well under the contract's 100 ceiling: a page a person can read. */
const SEARCH_PAGE_SIZE = 25;

export interface LogSearchScopeProps {
  since: string;
  until: string;
  projectId?: string;
  applicationId?: string;
  serviceNamespace: LogListFilterValue;
  serviceName: LogListFilterValue;
  environment: LogListFilterValue;
  baseUrl: string;
  apiKey: string;
}

type PanelState =
  | { phase: "idle" }
  | { phase: "loading" }
  | { phase: "failed"; message: string; retryable: boolean }
  | { phase: "loaded"; scan: LogSearchScan; nextCursor: string | null };

export function LogMessageSearchPanel(scope: LogSearchScopeProps) {
  const {
    since,
    until,
    projectId,
    applicationId,
    serviceNamespace,
    serviceName,
    environment,
    baseUrl,
    apiKey,
  } = scope;

  const [searchText, setSearchText] = useState("");
  const [items, setItems] = useState<LogSearchItem[]>([]);
  const [state, setState] = useState<PanelState>({ phase: "idle" });
  const controllerRef = useRef<AbortController | null>(null);

  // Abort whatever is in flight and drop every loaded message whenever
  // the identity or the scope this content was read under changes. The
  // typed text is cleared only for a CREDENTIAL change: a new identity
  // must not inherit the previous one's query, while re-scoping or
  // re-windowing an investigation is a normal thing to do with the same
  // query in hand.
  useEffect(() => {
    controllerRef.current?.abort();
    controllerRef.current = null;
    setItems([]);
    setState({ phase: "idle" });
  }, [
    baseUrl,
    apiKey,
    since,
    until,
    projectId,
    applicationId,
    serviceNamespace,
    serviceName,
    environment,
  ]);

  useEffect(() => {
    setSearchText("");
  }, [baseUrl, apiKey]);

  // Nothing is left running when this panel unmounts (a route change, or
  // the whole app closing) -- an audited content read in flight is still
  // a response carrying message content.
  useEffect(() => () => controllerRef.current?.abort(), []);

  async function runSearch(cursor: string | undefined, append: boolean) {
    controllerRef.current?.abort();
    const controller = new AbortController();
    controllerRef.current = controller;
    setState({ phase: "loading" });
    if (!append) setItems([]);
    try {
      const page = await searchLogs(
        { baseUrl, apiKey },
        {
          since,
          until,
          projectId,
          applicationId,
          serviceNamespace,
          serviceName,
          environment,
          // Resubmitted on every page by design: the cursor binds a
          // server-keyed authenticator over this text, never the text.
          searchText,
          limit: SEARCH_PAGE_SIZE,
          cursor,
        },
        controller.signal,
      );
      if (controller.signal.aborted) return;
      setItems((previous) => (append ? [...previous, ...page.items] : page.items));
      setState({ phase: "loaded", scan: page.scan, nextCursor: page.next_cursor });
    } catch (error: unknown) {
      if (controller.signal.aborted) return;
      if (error instanceof DOMException && error.name === "AbortError") return;
      const failure = logContentFailure(
        error instanceof Error ? error : new Error(String(error)),
      );
      // Partial results from an earlier page are dropped on failure
      // rather than left beside an error: a half-populated table beside
      // "temporarily unavailable" reads as a complete result.
      setItems([]);
      setState({
        phase: "failed",
        message: failure.message,
        retryable: failure.kind === "unavailable",
      });
    }
  }

  return (
    <section aria-labelledby="log-search-heading" className="log-search">
      <h3 id="log-search-heading">Message search</h3>
      <p>
        Searches the retained, permitted message text of logs in the window and filters above.
        Case-sensitive, literal substring &ndash; no wildcards or patterns. An empty search
        returns every log with a readable message. Each search is an audited content access.
      </p>
      <form
        className="filter-bar"
        aria-label="Log message search"
        onSubmit={(event) => {
          event.preventDefault();
          void runSearch(undefined, false);
        }}
      >
        <label htmlFor="log-search-text">
          Message contains
          <input
            id="log-search-text"
            type="text"
            value={searchText}
            maxLength={SEARCH_TEXT_MAX_LENGTH}
            autoComplete="off"
            // `name` is omitted deliberately: a named input in a form is
            // what browsers offer to remember and autofill, and search
            // text must not become persisted browser state.
            onChange={(event) => setSearchText(event.target.value)}
          />
        </label>
        <button type="submit">Search messages</button>
      </form>

      {state.phase === "loading" && <p role="status">Searching messages&hellip;</p>}

      {state.phase === "failed" && (
        <p role="alert" className="content-unavailable">
          {state.message}
          {state.retryable && (
            <>
              {" "}
              <button type="button" onClick={() => void runSearch(undefined, false)}>
                Retry
              </button>
            </>
          )}
        </p>
      )}

      {state.phase === "loaded" && (
        <>
          <p role="status" className="window-meta">
            {items.length === 0 && state.scan.exhausted && "No matches in this window."}
            {items.length === 0 && !state.scan.exhausted && "No matches yet -- this scan is incomplete."}
            {items.length > 0 &&
              (state.scan.exhausted
                ? `${items.length} message(s); the window was fully scanned.`
                : `${items.length} message(s) so far; this scan is incomplete.`)}
            {" "}
            Scanned {state.scan.scanned_record_count} record(s), {state.scan.scanned_byte_count}{" "}
            byte(s).
          </p>
          {!state.scan.exhausted && (
            <p role="status">
              The scan stopped before the end of the window, so more matches may exist. Narrow the
              window or filters, or continue scanning.
            </p>
          )}
          {items.length > 0 && (
            <table>
              <caption className="sr-only">Matching log messages</caption>
              <thead>
                <tr>
                  <th scope="col">Time</th>
                  <th scope="col">Service</th>
                  <th scope="col">Environment</th>
                  <th scope="col">Severity</th>
                  <th scope="col">Availability</th>
                  <th scope="col">Message</th>
                  <th scope="col">Trace</th>
                </tr>
              </thead>
              <tbody>
                {items.map((item) => (
                  <tr key={item.log_id}>
                    <td>{item.effective_event_time}</td>
                    <td>
                      {item.service_namespace ? `${item.service_namespace}/` : ""}
                      {item.service_name ?? "unknown"}
                      <br />
                      <small>
                        {item.project_id}/{item.application_id}
                      </small>
                    </td>
                    <td>{item.environment ?? "unknown"}</td>
                    <td data-severity={item.severity ?? undefined}>{item.severity ?? "unknown"}</td>
                    <td>{contentAvailabilityLabel(item.body_status)}</td>
                    <td>
                      {/* Inert text. A message is never HTML, never a
                          link, and never sent anywhere. */}
                      {item.body_status === "PRESENT" && item.body !== undefined ? (
                        <span className="log-message">{item.body}</span>
                      ) : (
                        <span className="content-unavailable">
                          {contentAvailabilityLabel(item.body_status)}
                        </span>
                      )}
                    </td>
                    <td>
                      {item.trace_id ? (
                        <Link to={`/trace?traceId=${encodeURIComponent(item.trace_id)}`}>
                          View trace
                        </Link>
                      ) : (
                        "-"
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
          {state.nextCursor !== null && (
            <button
              type="button"
              onClick={() => void runSearch(state.nextCursor ?? undefined, true)}
            >
              Continue scanning
            </button>
          )}
        </>
      )}
    </section>
  );
}
