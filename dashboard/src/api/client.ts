/**
 * OBS-08: the one place this dashboard talks to the network --
 * `docs/LOW_LEVEL_IMPLEMENTATION.md`: "No direct database, collector or
 * provider call from the browser." Every call here goes to the
 * tenant-scoped Query API only.
 *
 * Nine live routes exist (`query/api/app.py`): `GET /v0.1/ai/evaluations`,
 * `GET /v0.1/ai/evaluations/aggregates`,
 * `GET /v0.1/ai/evaluations/{evaluation_id}`,
 * `GET /v0.1/ai/traces/{trace_id}`, `GET /v0.1/ai/overview` (OBS-05/06
 * span-derived: request/error/latency/token/cost plus reliability
 * coverage), `GET /v0.1/ai/models` (same per-group, grouped by
 * provider/model/version), and `GET /v0.1/ai/requests` (one row per span,
 * `list_spans`'s own keyset pagination), plus ADR-022's two claim routes:
 * `GET /v0.1/ai/evaluations/{evaluation_id}/claims` (per-evaluation claim
 * findings, the request -> trace -> evaluation -> claim leg) and
 * `GET /v0.1/ai/claims/aggregates` (windowed supported/unsupported/
 * contradicted counts). `docs/LOW_LEVEL_IMPLEMENTATION.md` also names
 * `/v0.1/ai/reliability` -- it does not exist yet; a dedicated route
 * would add little over what `/v0.1/ai/evaluations`[`/aggregates`],
 * `/v0.1/ai/overview`'s own coverage cell and the claim aggregate already
 * expose -- see `pages/ReliabilityPage.tsx`'s own module docstring.
 *
 * ADR-024 Phase 5 adds a tenth:
 * `GET /v0.1/ai/evaluations/{evaluation_id}/claims/{claim_id}/interaction-snapshot`
 * -- still this same Query API, still same-origin; it is the one route
 * whose handler itself makes a second, server-to-server call (to
 * `factlama-reliability`'s own content-read API) rather than reading this
 * service's own storage, but that happens entirely behind the Query API,
 * never from this browser code.
 *
 * ADR-025 Phase 4 item 1 adds two more: `GET /v0.1/ai/logs/services`
 * (service/environment discovery, driving `LogsPage.tsx`'s own
 * pickers) and `POST /v0.1/ai/logs/list` (the metadata-only log list --
 * the one route here that is POST, not GET: see `listLogs`'s own
 * docstring for why).
 */

import { ApiError, apiErrorKindForStatus } from "./errors";
import type {
  AITrace,
  ClaimAggregatesResponse,
  ClaimFindingsListResponse,
  EvaluationAggregatesResponse,
  EvaluationClaimsResponse,
  EvaluationsListResponse,
  InteractionSnapshot,
  LogContentResponse,
  LogListResponse,
  LogSearchResponse,
  ModelsResponse,
  OverviewResponse,
  ReliabilityEvent,
  RequestsListResponse,
  ServiceDiscoveryResponse,
} from "./types";

interface ErrorBody {
  error?: { message?: string };
}

async function parseErrorMessage(response: Response): Promise<string> {
  try {
    const body = (await response.json()) as ErrorBody;
    if (body.error?.message) return body.error.message;
  } catch {
    // A non-JSON or empty error body falls through to the generic message
    // below -- this dashboard never invents detail the server didn't send.
  }
  return `request failed with HTTP ${response.status}`;
}

async function requestJson<T>(
  path: string,
  { baseUrl, apiKey }: { baseUrl: string; apiKey: string },
  signal?: AbortSignal,
  init?: { cache?: RequestCache },
): Promise<T> {
  let response: Response;
  try {
    response = await fetch(`${baseUrl}${path}`, {
      headers: { Authorization: `Bearer ${apiKey}` },
      signal,
      ...init,
    });
  } catch (cause) {
    if (cause instanceof DOMException && cause.name === "AbortError") throw cause;
    throw new ApiError(
      "network",
      "could not reach the Query API -- it may be unreachable or the connection settings may be wrong",
    );
  }

  if (!response.ok) {
    const message = await parseErrorMessage(response);
    throw new ApiError(apiErrorKindForStatus(response.status), message, response.status);
  }

  return (await response.json()) as T;
}

/**
 * `requestJson`'s own POST-with-JSON-body equivalent -- needed only by
 * `listLogs` below (`POST /v0.1/ai/logs/list`, the one route in this
 * API that is POST rather than GET: `log_list_request.schema.json`'s
 * own "omitted vs explicit null" filter discipline needs a JSON body,
 * which a query string cannot represent). A separate function rather
 * than extending `requestJson`'s own `init` so its `Authorization`
 * header can never be accidentally clobbered by a caller-supplied
 * `headers` override.
 */
async function requestJsonPost<T>(
  path: string,
  { baseUrl, apiKey }: { baseUrl: string; apiKey: string },
  body: Record<string, unknown>,
  signal?: AbortSignal,
  init?: { cache?: RequestCache },
): Promise<T> {
  let response: Response;
  try {
    response = await fetch(`${baseUrl}${path}`, {
      method: "POST",
      headers: { Authorization: `Bearer ${apiKey}`, "Content-Type": "application/json" },
      body: JSON.stringify(body),
      signal,
      ...init,
    });
  } catch (cause) {
    if (cause instanceof DOMException && cause.name === "AbortError") throw cause;
    throw new ApiError(
      "network",
      "could not reach the Query API -- it may be unreachable or the connection settings may be wrong",
    );
  }

  if (!response.ok) {
    const message = await parseErrorMessage(response);
    throw new ApiError(apiErrorKindForStatus(response.status), message, response.status);
  }

  return (await response.json()) as T;
}

/**
 * Shared by every list/aggregate route below -- `query/api/app.py`'s
 * `_narrow_tenant`: a caller authorized for a broad scope (a whole
 * tenant, or one project across applications) may narrow a single read
 * to one project/application; a caller whose own API key is already
 * narrower rejects a request to broaden or switch scope with a 403
 * (`errors.ts` maps that to `ApiError`'s `"forbidden"` kind).
 */
export interface ScopeFilterParams {
  projectId?: string;
  applicationId?: string;
}

export interface ListEvaluationsParams extends ScopeFilterParams {
  since?: string;
  until?: string;
  limit?: number;
  cursor?: string;
}

export interface QueryApiCredentials {
  baseUrl: string;
  apiKey: string;
}

function appendScopeFilters(search: URLSearchParams, params: ScopeFilterParams): void {
  if (params.projectId) search.set("project_id", params.projectId);
  if (params.applicationId) search.set("application_id", params.applicationId);
}

export function listEvaluations(
  credentials: QueryApiCredentials,
  params: ListEvaluationsParams = {},
  signal?: AbortSignal,
): Promise<EvaluationsListResponse> {
  const search = new URLSearchParams();
  if (params.since) search.set("since", params.since);
  if (params.until) search.set("until", params.until);
  if (params.limit !== undefined) search.set("limit", String(params.limit));
  if (params.cursor) search.set("cursor", params.cursor);
  appendScopeFilters(search, params);
  const query = search.toString();
  return requestJson<EvaluationsListResponse>(
    `/v0.1/ai/evaluations${query ? `?${query}` : ""}`,
    credentials,
    signal,
  );
}

export function getEvaluationAggregates(
  credentials: QueryApiCredentials,
  params: { since?: string; until?: string } & ScopeFilterParams = {},
  signal?: AbortSignal,
): Promise<EvaluationAggregatesResponse> {
  const search = new URLSearchParams();
  if (params.since) search.set("since", params.since);
  if (params.until) search.set("until", params.until);
  appendScopeFilters(search, params);
  const query = search.toString();
  return requestJson<EvaluationAggregatesResponse>(
    `/v0.1/ai/evaluations/aggregates${query ? `?${query}` : ""}`,
    credentials,
    signal,
  );
}

export function getEvaluation(
  credentials: QueryApiCredentials,
  evaluationId: string,
  signal?: AbortSignal,
): Promise<ReliabilityEvent> {
  return requestJson<ReliabilityEvent>(
    `/v0.1/ai/evaluations/${encodeURIComponent(evaluationId)}`,
    credentials,
    signal,
  );
}

export function getTrace(
  credentials: QueryApiCredentials,
  traceId: string,
  signal?: AbortSignal,
): Promise<AITrace> {
  return requestJson<AITrace>(`/v0.1/ai/traces/${encodeURIComponent(traceId)}`, credentials, signal);
}

export function getOverview(
  credentials: QueryApiCredentials,
  params: { since?: string; until?: string } & ScopeFilterParams = {},
  signal?: AbortSignal,
): Promise<OverviewResponse> {
  const search = new URLSearchParams();
  if (params.since) search.set("since", params.since);
  if (params.until) search.set("until", params.until);
  appendScopeFilters(search, params);
  const query = search.toString();
  return requestJson<OverviewResponse>(`/v0.1/ai/overview${query ? `?${query}` : ""}`, credentials, signal);
}

export function getModels(
  credentials: QueryApiCredentials,
  params: { since?: string; until?: string } & ScopeFilterParams = {},
  signal?: AbortSignal,
): Promise<ModelsResponse> {
  const search = new URLSearchParams();
  if (params.since) search.set("since", params.since);
  if (params.until) search.set("until", params.until);
  appendScopeFilters(search, params);
  const query = search.toString();
  return requestJson<ModelsResponse>(`/v0.1/ai/models${query ? `?${query}` : ""}`, credentials, signal);
}

export interface ListRequestsParams extends ScopeFilterParams {
  since?: string;
  until?: string;
  limit?: number;
  cursor?: string;
}

export function listRequests(
  credentials: QueryApiCredentials,
  params: ListRequestsParams = {},
  signal?: AbortSignal,
): Promise<RequestsListResponse> {
  const search = new URLSearchParams();
  if (params.since) search.set("since", params.since);
  if (params.until) search.set("until", params.until);
  if (params.limit !== undefined) search.set("limit", String(params.limit));
  if (params.cursor) search.set("cursor", params.cursor);
  appendScopeFilters(search, params);
  const query = search.toString();
  return requestJson<RequestsListResponse>(
    `/v0.1/ai/requests${query ? `?${query}` : ""}`,
    credentials,
    signal,
  );
}

export interface ListObservedServicesParams extends ScopeFilterParams {
  since?: string;
  until?: string;
}

/** ADR-025 Phase 4 item 1: `GET /v0.1/ai/logs/services` -- drives the
 * log list page's own service/environment picker, populated from what
 * this tenant has actually observed rather than a freeform text guess. */
export function listObservedServices(
  credentials: QueryApiCredentials,
  params: ListObservedServicesParams = {},
  signal?: AbortSignal,
): Promise<ServiceDiscoveryResponse> {
  const search = new URLSearchParams();
  if (params.since) search.set("since", params.since);
  if (params.until) search.set("until", params.until);
  appendScopeFilters(search, params);
  const query = search.toString();
  return requestJson<ServiceDiscoveryResponse>(
    `/v0.1/ai/logs/services${query ? `?${query}` : ""}`,
    credentials,
    signal,
  );
}

/**
 * Three real states, matching `log_list_request.schema.json`'s own
 * "omitted vs explicit null vs explicit value" discipline exactly:
 * `undefined` (field omitted -- "All," no restriction), `null`
 * (explicit JSON `null` -- "filter to exactly the explicit-unknown
 * rows"), or a `string` (filter to exactly this value).
 */
export type LogListFilterValue = string | null | undefined;

export interface ListLogsParams extends ScopeFilterParams {
  since: string;
  until: string;
  serviceNamespace?: LogListFilterValue;
  serviceName?: LogListFilterValue;
  environment?: LogListFilterValue;
  limit?: number;
  cursor?: string;
}

/**
 * ADR-025 Phase 4 item 1-2: `POST /v0.1/ai/logs/list`
 * (`log_list_request.schema.json`/`log_list_response.schema.json`).
 * `serviceNamespace`/`serviceName`/`environment` each carry a real third
 * state (`LogListFilterValue`) -- omitting the param means "All," `null`
 * means "filter for exactly the explicit-unknown rows," and a string
 * means an equality filter. `undefined` is the only state that omits the
 * JSON key entirely; `null` is sent as a real JSON `null`, never
 * collapsed with omission.
 */
export function listLogs(
  credentials: QueryApiCredentials,
  params: ListLogsParams,
  signal?: AbortSignal,
): Promise<LogListResponse> {
  const body: Record<string, unknown> = {
    window: { since: params.since, until: params.until },
  };
  if (params.projectId) body.project_id = params.projectId;
  if (params.applicationId) body.application_id = params.applicationId;
  if (params.serviceNamespace !== undefined) body.service_namespace = params.serviceNamespace;
  if (params.serviceName !== undefined) body.service_name = params.serviceName;
  if (params.environment !== undefined) body.environment = params.environment;
  if (params.limit !== undefined) body.limit = params.limit;
  if (params.cursor) body.cursor = params.cursor;
  return requestJsonPost<LogListResponse>("/v0.1/ai/logs/list", credentials, body, signal);
}

export interface SearchLogsParams extends ScopeFilterParams {
  since: string;
  until: string;
  serviceNamespace?: LogListFilterValue;
  serviceName?: LogListFilterValue;
  environment?: LogListFilterValue;
  /** Case-sensitive literal substring. `""` applies no text restriction. */
  searchText: string;
  limit?: number;
  cursor?: string;
}

/**
 * ADR-025 Phase 4 item 3 slices 2-3: `POST /v0.1/ai/logs/search`.
 *
 * Three things about this call are requirements rather than style:
 *
 * - **`searchText` travels in the body**, never in a URL. ADR-025 Section
 *   6: "never put it in a URL, cursor payload, analytics event or
 *   operational request log." Every caller of this function must keep it
 *   out of the address bar too -- see `LogsPage.tsx`.
 * - **`cache: "no-store"`**, for the reason
 *   `getClaimInteractionSnapshot` already documents: the response carries
 *   real message content and must never be served from the browser's HTTP
 *   cache regardless of what headers it carries.
 * - **The search text is resubmitted on every page**, including
 *   continuations. The server binds a keyed authenticator over it in the
 *   cursor rather than carrying the text itself, so a continuation
 *   without it (or with different text) is rejected by design.
 */
export function searchLogs(
  credentials: QueryApiCredentials,
  params: SearchLogsParams,
  signal?: AbortSignal,
): Promise<LogSearchResponse> {
  const body: Record<string, unknown> = {
    window: { since: params.since, until: params.until },
    search_text: params.searchText,
  };
  if (params.projectId) body.project_id = params.projectId;
  if (params.applicationId) body.application_id = params.applicationId;
  if (params.serviceNamespace !== undefined) body.service_namespace = params.serviceNamespace;
  if (params.serviceName !== undefined) body.service_name = params.serviceName;
  if (params.environment !== undefined) body.environment = params.environment;
  if (params.limit !== undefined) body.limit = params.limit;
  if (params.cursor) body.cursor = params.cursor;
  return requestJsonPost<LogSearchResponse>("/v0.1/ai/logs/search", credentials, body, signal, {
    cache: "no-store",
  });
}

/**
 * ADR-025 Phase 4 item 3 slice 1: `POST /v0.1/ai/logs/content` -- one
 * record's body, read by `log_id`.
 *
 * `POST` even though it is a lookup by id, and `no-store` for the same
 * reasons as `searchLogs`: a `log_id` in a URL lands in access logs and
 * browser history, and the response is message content.
 */
export function readLogContent(
  credentials: QueryApiCredentials,
  params: { logId: string } & ScopeFilterParams,
  signal?: AbortSignal,
): Promise<LogContentResponse> {
  const body: Record<string, unknown> = { log_id: params.logId };
  if (params.projectId) body.project_id = params.projectId;
  if (params.applicationId) body.application_id = params.applicationId;
  return requestJsonPost<LogContentResponse>("/v0.1/ai/logs/content", credentials, body, signal, {
    cache: "no-store",
  });
}

export function getEvaluationClaims(
  credentials: QueryApiCredentials,
  evaluationId: string,
  signal?: AbortSignal,
): Promise<EvaluationClaimsResponse> {
  return requestJson<EvaluationClaimsResponse>(
    `/v0.1/ai/evaluations/${encodeURIComponent(evaluationId)}/claims`,
    credentials,
    signal,
  );
}

export interface ListClaimFindingsParams extends ScopeFilterParams {
  since?: string;
  until?: string;
  limit?: number;
  cursor?: string;
}

/**
 * `GET /v0.1/ai/claims` -- `/v0.1/ai/claims/aggregates`'s own counts,
 * broken out one row per claim finding so the Reliability page can show
 * which claim backs a count and link to its evaluation.
 */
export function listClaimFindings(
  credentials: QueryApiCredentials,
  params: ListClaimFindingsParams = {},
  signal?: AbortSignal,
): Promise<ClaimFindingsListResponse> {
  const search = new URLSearchParams();
  if (params.since) search.set("since", params.since);
  if (params.until) search.set("until", params.until);
  if (params.limit !== undefined) search.set("limit", String(params.limit));
  if (params.cursor) search.set("cursor", params.cursor);
  appendScopeFilters(search, params);
  const query = search.toString();
  return requestJson<ClaimFindingsListResponse>(
    `/v0.1/ai/claims${query ? `?${query}` : ""}`,
    credentials,
    signal,
  );
}

/**
 * ADR-024 Phase 5: the one call this dashboard makes for actual claim
 * content (text/evidence/citations) -- still the Query API only (the
 * relay route forwards server-to-server to Reliability's own content-read
 * API; `docs/LOW_LEVEL_IMPLEMENTATION.md`'s "no direct ... provider call
 * from the browser" stays true). Callers must invoke this only on an
 * explicit user action (e.g. an "Investigate" toggle), never eagerly on
 * page load -- `ClaimInteractionPanel.tsx` is the one place that does.
 */
export function getClaimInteractionSnapshot(
  credentials: QueryApiCredentials,
  evaluationId: string,
  claimId: string,
  signal?: AbortSignal,
): Promise<InteractionSnapshot> {
  // Review finding: this is raw claim content (text/evidence/citations) --
  // it must never be served from the browser's HTTP cache, regardless of
  // what headers the response carries.
  return requestJson<InteractionSnapshot>(
    `/v0.1/ai/evaluations/${encodeURIComponent(evaluationId)}/claims/${encodeURIComponent(claimId)}/interaction-snapshot`,
    credentials,
    signal,
    { cache: "no-store" },
  );
}

export function getClaimAggregates(
  credentials: QueryApiCredentials,
  params: { since?: string; until?: string } & ScopeFilterParams = {},
  signal?: AbortSignal,
): Promise<ClaimAggregatesResponse> {
  const search = new URLSearchParams();
  if (params.since) search.set("since", params.since);
  if (params.until) search.set("until", params.until);
  appendScopeFilters(search, params);
  const query = search.toString();
  return requestJson<ClaimAggregatesResponse>(
    `/v0.1/ai/claims/aggregates${query ? `?${query}` : ""}`,
    credentials,
    signal,
  );
}
