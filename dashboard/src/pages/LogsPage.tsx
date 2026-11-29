/**
 * ADR-025 Phase 4 items 1 and 4: the log explorer --
 * `POST /v0.1/ai/logs/list` (`list_logs`) for metadata, plus the two
 * governed content surfaces item 4 adds on top of it. One row per stored
 * `NormalizedLog`, newest `effective_event_time` first.
 *
 * **The list itself is still a metadata-only read.** Loading this page
 * requests no message content and causes no audited content access: the
 * `Body` column shows each row's availability, and a message is fetched
 * only when a person clicks "Show message" on that row (`LogMessageCell`,
 * `POST /v0.1/ai/logs/content`) or runs a search (`LogMessageSearchPanel`,
 * `POST /v0.1/ai/logs/search`). Both are explicitly invoked, both require
 * the distinct log-content read grant and a content-bearing capture
 * policy, and both are audited server-side -- which is exactly why
 * neither may happen as a side effect of navigating here.
 *
 * The service/environment pickers below are populated from
 * `GET /v0.1/ai/logs/services` (`listObservedServices`) -- "reuse the
 * existing service discovery endpoint" -- rather than freeform text
 * inputs, so a user picks from what this tenant has actually observed
 * instead of guessing a spelling. Each picker carries all three of
 * `log_list_request.schema.json`'s own filter states: "All" (the
 * dimension is omitted entirely), an explicit "Unknown" option (bound to
 * JSON `null` -- "filter to exactly the explicit-unknown rows"), and
 * each discovered value.
 *
 * Independent review (2026-11-26) found a real regression in the first
 * version of this picker: it used the raw discovered STRING as the
 * `<option>`'s own HTML `value`, and "All" also used `""` as its value --
 * a tenant whose own discovered service/namespace/environment happens to
 * be the literal empty string then shared the exact same `<option
 * value="">` as "All" itself, making the two indistinguishable in the
 * DOM; selecting the real empty-string value actually submitted "All"
 * (omitted the filter), silently widening the query instead of narrowing
 * it. Fixed by giving every option a SYNTHETIC, positional id (`ALL_ID`/
 * `UNKNOWN_ID`/`v0`, `v1`, ... for discovered values) that is never
 * derived from the discovered content at all -- the `<select>`'s own
 * `value` is always one of these ids, and `selectedFilterValue` is the
 * one place that maps an id back to the real `LogListFilterValue`
 * (`undefined`/`null`/the discovered string, however that string is
 * spelled, including `""`).
 */

import { useEffect, useMemo, useState } from "react";
import { Link } from "react-router-dom";

import { listLogs, listObservedServices, type LogListFilterValue } from "../api/client";
import { AsyncSection } from "../components/AsyncSection";
import { FilterBar } from "../components/FilterBar";
import { LogMessageCell } from "../components/LogMessageCell";
import { LogMessageSearchPanel } from "../components/LogMessageSearchPanel";
import { useApiConfig } from "../lib/apiConfig";
import { useDashboardFilters } from "../lib/dashboardFilters";
import { useQuery } from "../lib/useQuery";

const PAGE_SIZE = 25;

const ALL_ID = "all";
const UNKNOWN_ID = "unknown";

interface PickerOption {
  /** Synthetic, positional -- `v0`, `v1`, ... in array order. Never
   * derived from `label`, so it can never collide with `ALL_ID`/
   * `UNKNOWN_ID` or with another option's own id, regardless of what any
   * discovered string is spelled as (including `""` or literally
   * `"unknown"`). */
  id: string;
  /** The real, discovered value -- may legitimately be `""`. */
  label: string;
}

function buildPickerOptions(discovered: string[]): PickerOption[] {
  return discovered.map((label, index) => ({ id: `v${index}`, label }));
}

function selectedFilterValue(selectedId: string, options: PickerOption[]): LogListFilterValue {
  if (selectedId === ALL_ID) return undefined;
  if (selectedId === UNKNOWN_ID) return null;
  return options.find((option) => option.id === selectedId)?.label;
}

function distinctSorted(values: (string | null)[]): string[] {
  return Array.from(new Set(values.filter((v): v is string => v !== null))).sort();
}

export function LogsPage() {
  const { baseUrl, apiKey } = useApiConfig();
  const filters = useDashboardFilters();
  const { since, until, projectId, applicationId } = filters;

  const [serviceNamespaceId, setServiceNamespaceId] = useState(ALL_ID);
  const [serviceNameId, setServiceNameId] = useState(ALL_ID);
  const [environmentId, setEnvironmentId] = useState(ALL_ID);
  const [cursor, setCursor] = useState<string | undefined>(undefined);
  const [cursorHistory, setCursorHistory] = useState<(string | undefined)[]>([]);

  // Discovery re-fetches whenever window/scope changes, which can change
  // what each `vN` id now refers to (or whether it still exists at all)
  // -- reset every picker back to "All" alongside it, rather than risk a
  // stale id silently pointing at a different discovered value.
  useEffect(() => {
    setServiceNamespaceId(ALL_ID);
    setServiceNameId(ALL_ID);
    setEnvironmentId(ALL_ID);
  }, [since, until, projectId, applicationId]);

  const discoveryState = useQuery(
    (signal) => listObservedServices({ baseUrl, apiKey }, { since, until, projectId, applicationId }, signal),
    [baseUrl, apiKey, since, until, projectId, applicationId],
  );
  const discoveryEntries = useMemo(
    () => (discoveryState.status === "success" ? discoveryState.data.entries : []),
    [discoveryState],
  );
  const namespaceOptions = useMemo(
    () => buildPickerOptions(distinctSorted(discoveryEntries.map((e) => e.service_namespace))),
    [discoveryEntries],
  );
  const serviceNameOptions = useMemo(
    () => buildPickerOptions(distinctSorted(discoveryEntries.map((e) => e.service_name))),
    [discoveryEntries],
  );
  const environmentOptions = useMemo(
    () => buildPickerOptions(distinctSorted(discoveryEntries.map((e) => e.environment))),
    [discoveryEntries],
  );

  const serviceNamespaceFilter = selectedFilterValue(serviceNamespaceId, namespaceOptions);
  const serviceNameFilter = selectedFilterValue(serviceNameId, serviceNameOptions);
  const environmentFilter = selectedFilterValue(environmentId, environmentOptions);

  useEffect(() => {
    setCursor(undefined);
    setCursorHistory([]);
  }, [since, until, projectId, applicationId, serviceNamespaceFilter, serviceNameFilter, environmentFilter]);

  const logsState = useQuery(
    (signal) =>
      listLogs(
        { baseUrl, apiKey },
        {
          since,
          until,
          projectId,
          applicationId,
          serviceNamespace: serviceNamespaceFilter,
          serviceName: serviceNameFilter,
          environment: environmentFilter,
          limit: PAGE_SIZE,
          cursor,
        },
        signal,
      ),
    [
      baseUrl,
      apiKey,
      since,
      until,
      projectId,
      applicationId,
      serviceNamespaceFilter,
      serviceNameFilter,
      environmentFilter,
      cursor,
    ],
  );

  return (
    <section aria-labelledby="logs-heading">
      <h2 id="logs-heading">Logs</h2>
      <p>Metadata only -- no log body is ever shown here. One row per stored log record.</p>
      <FilterBar filters={filters} />
      <form className="filter-bar" aria-label="Log filters" onSubmit={(event) => event.preventDefault()}>
        <label htmlFor="log-filter-namespace">
          Service namespace
          <select
            id="log-filter-namespace"
            value={serviceNamespaceId}
            onChange={(event) => setServiceNamespaceId(event.target.value)}
          >
            <option value={ALL_ID}>All</option>
            <option value={UNKNOWN_ID}>Unknown</option>
            {namespaceOptions.map((option) => (
              <option key={option.id} value={option.id}>
                {option.label}
              </option>
            ))}
          </select>
        </label>
        <label htmlFor="log-filter-service">
          Service name
          <select
            id="log-filter-service"
            value={serviceNameId}
            onChange={(event) => setServiceNameId(event.target.value)}
          >
            <option value={ALL_ID}>All</option>
            <option value={UNKNOWN_ID}>Unknown</option>
            {serviceNameOptions.map((option) => (
              <option key={option.id} value={option.id}>
                {option.label}
              </option>
            ))}
          </select>
        </label>
        <label htmlFor="log-filter-environment">
          Environment
          <select
            id="log-filter-environment"
            value={environmentId}
            onChange={(event) => setEnvironmentId(event.target.value)}
          >
            <option value={ALL_ID}>All</option>
            <option value={UNKNOWN_ID}>Unknown</option>
            {environmentOptions.map((option) => (
              <option key={option.id} value={option.id}>
                {option.label}
              </option>
            ))}
          </select>
        </label>
      </form>
      <AsyncSection
        state={logsState}
        isEmpty={(data) => data.items.length === 0}
        emptyMessage="No logs in this window."
        render={(data) => (
          <>
            {/* `log_list_response.schema.json` carries no `as_of` field
               (unlike the evaluations/requests responses) -- this
               deliberately does not fabricate one via the client clock,
               per `docs/dashboard.md`'s own "never invent detail the
               server didn't send" discipline. */}
            <p className="window-meta">
              <span className="meta-pulse" aria-hidden="true" />
              Window: {data.window.since} &ndash; {data.window.until} &middot; sample size:{" "}
              {data.items.length}
            </p>
            <table>
              <caption className="sr-only">Logs</caption>
              <thead>
                <tr>
                  <th scope="col">Time</th>
                  <th scope="col">Log ID</th>
                  <th scope="col">Service</th>
                  <th scope="col">Environment</th>
                  <th scope="col">Severity</th>
                  <th scope="col">Body</th>
                  <th scope="col">Trace</th>
                </tr>
              </thead>
              <tbody>
                {data.items.map((log) => (
                  <tr key={log.log_id}>
                    <td>{log.effective_event_time}</td>
                    <td>{log.log_id}</td>
                    <td>
                      {log.service_namespace ? `${log.service_namespace}/` : ""}
                      {log.service_name ?? "unknown"}
                    </td>
                    <td>{log.environment ?? "unknown"}</td>
                    <td data-severity={log.severity ?? undefined}>{log.severity ?? "unknown"}</td>
                    <td>
                      <LogMessageCell
                        logId={log.log_id}
                        bodyStatus={log.body_status}
                        projectId={log.project_id}
                        applicationId={log.application_id}
                        baseUrl={baseUrl}
                        apiKey={apiKey}
                      />
                    </td>
                    <td>
                      {log.trace_id ? (
                        <Link to={`/trace?traceId=${encodeURIComponent(log.trace_id)}`}>View trace</Link>
                      ) : (
                        "-"
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
            <nav aria-label="Logs pagination">
              <button
                type="button"
                disabled={cursorHistory.length === 0}
                onClick={() => {
                  const previous = cursorHistory[cursorHistory.length - 1];
                  setCursorHistory(cursorHistory.slice(0, -1));
                  setCursor(previous);
                }}
              >
                Previous page
              </button>
              <button
                type="button"
                disabled={!data.next_cursor}
                onClick={() => {
                  setCursorHistory([...cursorHistory, cursor]);
                  setCursor(data.next_cursor ?? undefined);
                }}
              >
                Next page
              </button>
            </nav>
          </>
        )}
      />
      {/* Rendered OUTSIDE the `AsyncSection` above on purpose: a content
          outage, a denial or an empty metadata window must not take the
          search box away, and a failing search must not disturb the
          metadata table -- ADR-025 Section 6: "Keep metadata exploration
          usable during a content-store outage." */}
      <LogMessageSearchPanel
        since={since}
        until={until}
        projectId={projectId}
        applicationId={applicationId}
        serviceNamespace={serviceNamespaceFilter}
        serviceName={serviceNameFilter}
        environment={environmentFilter}
        baseUrl={baseUrl}
        apiKey={apiKey}
      />
    </section>
  );
}
