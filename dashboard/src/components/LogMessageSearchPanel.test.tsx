/**
 * ADR-025 Phase 4 item 4: the governed message-search panel.
 *
 * Rendered standalone with explicit props rather than through
 * `LogsPage`, so each requirement is exercised directly: the page's own
 * wiring (that this panel sits outside the metadata `AsyncSection`, and
 * receives the resolved filters) is covered in `LogsPage.test.tsx`.
 */

import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { LogMessageSearchPanel, type LogSearchScopeProps } from "./LogMessageSearchPanel";

const SCOPE: LogSearchScopeProps = {
  since: "2026-11-27T00:00:00Z",
  until: "2026-11-28T00:00:00Z",
  projectId: undefined,
  applicationId: undefined,
  serviceNamespace: undefined,
  serviceName: undefined,
  environment: undefined,
  baseUrl: "",
  apiKey: "test-key",
};

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

function searchPage({
  items = [item()],
  exhausted = true,
  nextCursor = null as string | null,
  scannedRecords = 3,
  scannedBytes = 120,
} = {}) {
  return {
    schema_version: "0.1",
    window: { since: SCOPE.since, until: SCOPE.until },
    items,
    next_cursor: nextCursor,
    scan: {
      scanned_record_count: scannedRecords,
      scanned_byte_count: scannedBytes,
      exhausted,
    },
  };
}

function item({
  logId = "log-1",
  body = "payment declined for order 42" as string | undefined,
  bodyStatus = "PRESENT",
  traceId = "a".repeat(32) as string | null,
} = {}) {
  return {
    log_id: logId,
    project_id: "p1",
    application_id: "a1",
    effective_event_time: "2026-11-27T12:00:00Z",
    service_namespace: null,
    service_name: "checkout-api",
    environment: "production",
    ...(traceId ? { trace_id: traceId, span_id: "b".repeat(16) } : {}),
    severity: "ERROR",
    body_status: bodyStatus,
    ...(body === undefined ? {} : { body }),
  };
}

function mockSearch(pages: unknown[] | Response) {
  const queue = Array.isArray(pages) ? [...pages] : null;
  vi.mocked(fetch).mockImplementation(async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    if (!url.includes("/v0.1/ai/logs/search")) throw new Error(`unexpected fetch: ${url}`);
    expect(init?.method).toBe("POST");
    if (queue === null) return pages as Response;
    return jsonResponse(queue.length > 1 ? queue.shift() : queue[0]);
  });
}

function renderPanel(overrides: Partial<LogSearchScopeProps> = {}) {
  const props = { ...SCOPE, ...overrides };
  const view = render(
    <MemoryRouter>
      <LogMessageSearchPanel {...props} />
    </MemoryRouter>,
  );
  return {
    ...view,
    rerenderWith: (next: Partial<LogSearchScopeProps>) =>
      view.rerender(
        <MemoryRouter>
          <LogMessageSearchPanel {...props} {...next} />
        </MemoryRouter>,
      ),
  };
}

async function search(text: string) {
  if (text) await userEvent.type(screen.getByLabelText("Message contains"), text);
  await userEvent.click(screen.getByRole("button", { name: "Search messages" }));
}

function searchBodies(): Record<string, unknown>[] {
  return vi
    .mocked(fetch)
    .mock.calls.filter(([input]) => String(input).includes("/v0.1/ai/logs/search"))
    .map(([, init]) => JSON.parse(String((init as RequestInit).body)));
}

describe("LogMessageSearchPanel", () => {
  beforeEach(() => {
    vi.stubGlobal("fetch", vi.fn());
  });

  afterEach(() => {
    window.localStorage.clear();
    window.sessionStorage.clear();
    vi.unstubAllGlobals();
  });

  it("fetches nothing until a search is explicitly submitted", async () => {
    mockSearch([searchPage()]);

    renderPanel();

    // Rendering the panel, and even typing into it, is not an access.
    await userEvent.type(screen.getByLabelText("Message contains"), "declined");
    expect(fetch).not.toHaveBeenCalled();

    await userEvent.click(screen.getByRole("button", { name: "Search messages" }));
    await waitFor(() => expect(fetch).toHaveBeenCalledTimes(1));
  });

  it("sends the search text in the POST body, never in the URL, and with no-store", async () => {
    mockSearch([searchPage()]);
    renderPanel();

    await search("declined");

    await waitFor(() => expect(screen.getByText("payment declined for order 42")).toBeInTheDocument());
    const [input, init] = vi.mocked(fetch).mock.calls[0];
    expect(String(input)).toBe("/v0.1/ai/logs/search");
    expect(String(input)).not.toContain("declined");
    expect((init as RequestInit).cache).toBe("no-store");
    expect(searchBodies()[0].search_text).toBe("declined");
  });

  it("keeps the search text and the message out of persisted browser state", async () => {
    mockSearch([searchPage()]);
    renderPanel();

    await search("declined");
    await waitFor(() => expect(screen.getByText("payment declined for order 42")).toBeInTheDocument());

    const persisted = [
      ...Object.entries(window.localStorage),
      ...Object.entries(window.sessionStorage),
    ].flat().join("|");
    expect(persisted).not.toContain("declined");
    expect(persisted).not.toContain("payment declined for order 42");
    // The input is unnamed, so the browser has nothing to autofill from.
    expect(screen.getByLabelText("Message contains")).not.toHaveAttribute("name");
  });

  it("renders a message as inert text, never as markup", async () => {
    const hostile = '<img src=x onerror="alert(1)"> &amp; <b>bold</b>';
    mockSearch([searchPage({ items: [item({ body: hostile })] })]);
    renderPanel();

    await search("");

    const cell = await screen.findByText(hostile);
    // The angle brackets survived as text: nothing was parsed as HTML.
    expect(cell.textContent).toBe(hostile);
    expect(cell.querySelector("img")).toBeNull();
    expect(cell.querySelector("b")).toBeNull();
  });

  it("distinguishes a complete no-match result from an incomplete scan", async () => {
    mockSearch([searchPage({ items: [], exhausted: true })]);
    const { rerenderWith } = renderPanel();

    await search("nothing");
    await waitFor(() => expect(screen.getByText(/No matches in this window/)).toBeInTheDocument());
    expect(screen.queryByText(/scan is incomplete/)).not.toBeInTheDocument();

    // A different outcome for the same empty page: the scan stopped early.
    mockSearch([searchPage({ items: [], exhausted: false, nextCursor: "cursor-2" })]);
    rerenderWith({ apiKey: "test-key-2" });
    await search("nothing");

    await waitFor(() => expect(screen.getByText(/No matches yet/)).toBeInTheDocument());
    expect(screen.getByText(/more matches may exist/)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Continue scanning" })).toBeInTheDocument();
  });

  it("continues a partial scan with the same text plus the cursor, appending results", async () => {
    mockSearch([
      searchPage({ items: [item({ logId: "log-1" })], exhausted: false, nextCursor: "cursor-2" }),
      searchPage({ items: [item({ logId: "log-2", body: "second message" })], exhausted: true }),
    ]);
    renderPanel();

    await search("message");
    await waitFor(() => expect(screen.getByText("payment declined for order 42")).toBeInTheDocument());

    await userEvent.click(screen.getByRole("button", { name: "Continue scanning" }));

    await waitFor(() => expect(screen.getByText("second message")).toBeInTheDocument());
    // The earlier page's match is still shown -- continuing a scan adds
    // to the result, it does not discard what was already found.
    expect(screen.getByText("payment declined for order 42")).toBeInTheDocument();
    const bodies = searchBodies();
    expect(bodies[1]).toMatchObject({ search_text: "message", cursor: "cursor-2" });
    // The window is resubmitted verbatim, as the contract requires.
    expect(bodies[1].window).toEqual({ since: SCOPE.since, until: SCOPE.until });
    expect(screen.queryByRole("button", { name: "Continue scanning" })).not.toBeInTheDocument();
  });

  it("shows the server's bounded denial message, and distinguishes the two denials", async () => {
    mockSearch(
      jsonResponse(
        { error: { code: "FORBIDDEN", message: "this credential is not authorized to read log message content" } },
        403,
      ),
    );
    const { rerenderWith } = renderPanel();

    await search("declined");
    await waitFor(() =>
      expect(screen.getByRole("alert")).toHaveTextContent(/not authorized to read log message content/),
    );
    expect(screen.queryByRole("button", { name: "Retry" })).not.toBeInTheDocument();

    mockSearch(
      jsonResponse(
        { error: { code: "FORBIDDEN", message: "log message content is not readable under the current capture policy" } },
        403,
      ),
    );
    rerenderWith({ apiKey: "other-key" });
    await search("declined");

    await waitFor(() =>
      expect(screen.getByRole("alert")).toHaveTextContent(/not readable under the current capture policy/),
    );
  });

  it("shows a retryable error for a dependency outage", async () => {
    mockSearch(jsonResponse({ error: { code: "DEPENDENCY_UNAVAILABLE", message: "x" } }, 503));
    renderPanel();

    await search("declined");

    await waitFor(() => expect(screen.getByRole("alert")).toHaveTextContent(/temporarily unavailable/));
    const retry = screen.getByRole("button", { name: "Retry" });

    mockSearch([searchPage()]);
    await userEvent.click(retry);
    await waitFor(() => expect(screen.getByText("payment declined for order 42")).toBeInTheDocument());
  });

  it("clears loaded messages when the scope changes, keeping the typed query", async () => {
    mockSearch([searchPage()]);
    const { rerenderWith } = renderPanel();

    await search("declined");
    await waitFor(() => expect(screen.getByText("payment declined for order 42")).toBeInTheDocument());

    rerenderWith({ serviceName: "billing-api" });

    expect(screen.queryByText("payment declined for order 42")).not.toBeInTheDocument();
    // Re-scoping an investigation keeps the query in hand; only the
    // content read under the old scope is discarded.
    expect(screen.getByLabelText("Message contains")).toHaveValue("declined");
  });

  it("clears loaded messages AND the typed query when the credential changes", async () => {
    mockSearch([searchPage()]);
    const { rerenderWith } = renderPanel();

    await search("declined");
    await waitFor(() => expect(screen.getByText("payment declined for order 42")).toBeInTheDocument());

    rerenderWith({ apiKey: "a-different-key" });

    expect(screen.queryByText("payment declined for order 42")).not.toBeInTheDocument();
    expect(screen.getByLabelText("Message contains")).toHaveValue("");
  });

  it("preserves authorized trace navigation from a match", async () => {
    mockSearch([searchPage()]);
    renderPanel();

    await search("declined");

    const link = await screen.findByRole("link", { name: "View trace" });
    expect(link).toHaveAttribute("href", expect.stringContaining("/trace?traceId="));
  });

  it("reports a non-PRESENT availability instead of a message", async () => {
    mockSearch([searchPage({ items: [item({ body: undefined, bodyStatus: "REDACTED" })] })]);
    renderPanel();

    await search("");

    await waitFor(() => expect(screen.getAllByText("Redacted").length).toBeGreaterThan(0));
  });

  it("bounds the search text at the contract's own 256-character limit", () => {
    renderPanel();
    expect(screen.getByLabelText("Message contains")).toHaveAttribute("maxLength", "256");
  });
});
