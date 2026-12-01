import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { ApiConfigProvider } from "../lib/apiConfig";
import { LogsPage } from "./LogsPage";

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
}

function discoveryResponse() {
  return {
    schema_version: "0.1",
    window: { since: "2026-10-27T00:00:00Z", until: "2026-10-28T00:00:00Z" },
    generated_at: "2026-10-28T00:00:00Z",
    entries: [
      {
        project_id: "p1",
        application_id: "a1",
        service_namespace: null,
        service_name: "checkout-api",
        environment: "production",
        last_observed_at: "2026-10-28T00:00:00Z",
      },
      {
        project_id: "p1",
        application_id: "a1",
        service_namespace: null,
        service_name: "billing-api",
        environment: "staging",
        last_observed_at: "2026-10-28T00:00:00Z",
      },
    ],
    truncated: false,
    next_cursor: null,
  };
}

function discoveryResponseWithEmptyStringService() {
  const base = discoveryResponse();
  return {
    ...base,
    entries: [
      ...base.entries,
      {
        project_id: "p1",
        application_id: "a1",
        service_namespace: null,
        service_name: "", // a real, legitimately empty-string service name
        environment: "production",
        last_observed_at: "2026-10-28T00:00:00Z",
      },
    ],
  };
}

function logListPage(logId: string, nextCursor: string | null, traceId: string | null = "a".repeat(32)) {
  return {
    schema_version: "0.1",
    window: { since: "2026-10-27T00:00:00Z", until: "2026-10-28T00:00:00Z" },
    items: [
      {
        log_id: logId,
        project_id: "p1",
        application_id: "a1",
        effective_event_time: "2026-10-27T12:00:00Z",
        service_namespace: null,
        service_name: "checkout-api",
        environment: "production",
        ...(traceId ? { trace_id: traceId, span_id: "b".repeat(16) } : {}),
        severity: "ERROR",
        body_status: "NOT_CAPTURED",
      },
    ],
    next_cursor: nextCursor,
  };
}

function mockFetchFor({
  discovery = discoveryResponse(),
  list,
}: {
  discovery?: ReturnType<typeof discoveryResponse>;
  list: ReturnType<typeof logListPage> | ReturnType<typeof logListPage>[];
}) {
  const listResponses = Array.isArray(list) ? [...list] : [list];
  vi.mocked(fetch).mockImplementation(async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    if (url.includes("/v0.1/ai/logs/services")) {
      return jsonResponse(discovery);
    }
    if (url.includes("/v0.1/ai/logs/list") && init?.method === "POST") {
      const next = listResponses.length > 1 ? listResponses.shift()! : listResponses[0];
      return jsonResponse(next);
    }
    throw new Error(`unexpected fetch: ${init?.method ?? "GET"} ${url}`);
  });
}

function renderPage() {
  return render(
    <MemoryRouter>
      <ApiConfigProvider>
        <LogsPage />
      </ApiConfigProvider>
    </MemoryRouter>,
  );
}

describe("LogsPage", () => {
  beforeEach(() => {
    window.localStorage.setItem("factlama.dashboard.apiKey", "test-key");
    vi.stubGlobal("fetch", vi.fn());
  });

  afterEach(() => {
    window.localStorage.clear();
    vi.unstubAllGlobals();
  });

  it("renders a row per log with a working trace link, and pages forward", async () => {
    mockFetchFor({
      list: [logListPage("log-1", "cursor-2"), logListPage("log-2", null)],
    });

    renderPage();

    await waitFor(() => expect(screen.getByText("log-1")).toBeInTheDocument());
    expect(screen.getByRole("link", { name: "View trace" })).toHaveAttribute(
      "href",
      expect.stringContaining("/trace?traceId="),
    );

    const nextButton = screen.getByRole("button", { name: "Next page" });
    expect(screen.getByRole("button", { name: "Previous page" })).toBeDisabled();
    await userEvent.click(nextButton);

    await waitFor(() => expect(screen.getByText("log-2")).toBeInTheDocument());
    expect(screen.getByRole("button", { name: "Next page" })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Previous page" })).not.toBeDisabled();
  });

  it("renders no trace link when a log carries no trace_id", async () => {
    mockFetchFor({ list: logListPage("log-no-trace", null, null) });
    renderPage();
    await waitFor(() => expect(screen.getByText("log-no-trace")).toBeInTheDocument());
    expect(screen.queryByRole("link", { name: "View trace" })).not.toBeInTheDocument();
  });

  it("populates the service picker from discovery and re-fetches the list with the chosen filter", async () => {
    mockFetchFor({ list: logListPage("log-1", null) });
    renderPage();
    await waitFor(() => expect(screen.getByText("log-1")).toBeInTheDocument());

    await waitFor(() => {
      const option = screen.getByRole("option", { name: "billing-api" });
      expect(option).toBeInTheDocument();
    });

    await userEvent.selectOptions(screen.getByLabelText("Service name"), "billing-api");

    await waitFor(() => {
      const postCalls = vi
        .mocked(fetch)
        .mock.calls.filter(
          ([, init]) => (init as RequestInit | undefined)?.method === "POST",
        );
      const lastBody = JSON.parse(String((postCalls.at(-1)?.[1] as RequestInit).body));
      expect(lastBody.service_name).toBe("billing-api");
    });
  });

  it("selecting Unknown sends an explicit null filter, distinct from All (omitted)", async () => {
    mockFetchFor({ list: logListPage("log-1", null) });
    renderPage();
    await waitFor(() => expect(screen.getByText("log-1")).toBeInTheDocument());

    await userEvent.selectOptions(screen.getByLabelText("Service name"), "Unknown");

    await waitFor(() => {
      const postCalls = vi
        .mocked(fetch)
        .mock.calls.filter(([, init]) => (init as RequestInit | undefined)?.method === "POST");
      const lastBody = JSON.parse(String((postCalls.at(-1)?.[1] as RequestInit).body));
      expect(lastBody).toHaveProperty("service_name", null);
    });

    await userEvent.selectOptions(screen.getByLabelText("Service name"), "All");

    await waitFor(() => {
      const postCalls = vi
        .mocked(fetch)
        .mock.calls.filter(([, init]) => (init as RequestInit | undefined)?.method === "POST");
      const lastBody = JSON.parse(String((postCalls.at(-1)?.[1] as RequestInit).body));
      expect(lastBody).not.toHaveProperty("service_name");
    });
  });

  it("regression: a discovered empty-string value is selectable and distinct from All and Unknown", async () => {
    mockFetchFor({ discovery: discoveryResponseWithEmptyStringService(), list: logListPage("log-1", null) });
    renderPage();
    await waitFor(() => expect(screen.getByText("log-1")).toBeInTheDocument());

    const select = (await screen.findByLabelText("Service name")) as HTMLSelectElement;
    await waitFor(() => expect(select.options.length).toBeGreaterThan(2));
    const emptyStringOption = Array.from(select.options).find(
      (option) => option.value !== "all" && option.value !== "unknown" && option.text === "",
    );
    expect(emptyStringOption).toBeDefined();

    // Selecting the real empty-string value must send that literal value
    // -- never collapse into "All" (omitted) just because its own label
    // happens to be the empty string.
    await userEvent.selectOptions(select, emptyStringOption!);
    await waitFor(() => {
      const postCalls = vi
        .mocked(fetch)
        .mock.calls.filter(([, init]) => (init as RequestInit | undefined)?.method === "POST");
      const lastBody = JSON.parse(String((postCalls.at(-1)?.[1] as RequestInit).body));
      expect(lastBody).toHaveProperty("service_name", "");
    });

    // Switching to "All" afterward must omit the key entirely -- a
    // DIFFERENT request shape from the empty-string selection above.
    await userEvent.selectOptions(select, "All");
    await waitFor(() => {
      const postCalls = vi
        .mocked(fetch)
        .mock.calls.filter(([, init]) => (init as RequestInit | undefined)?.method === "POST");
      const lastBody = JSON.parse(String((postCalls.at(-1)?.[1] as RequestInit).body));
      expect(lastBody).not.toHaveProperty("service_name");
    });

    // And "Unknown" must send null -- a THIRD, independently distinct
    // request shape from both of the above.
    await userEvent.selectOptions(select, "Unknown");
    await waitFor(() => {
      const postCalls = vi
        .mocked(fetch)
        .mock.calls.filter(([, init]) => (init as RequestInit | undefined)?.method === "POST");
      const lastBody = JSON.parse(String((postCalls.at(-1)?.[1] as RequestInit).body));
      expect(lastBody).toHaveProperty("service_name", null);
    });
  });

  it("shows an explicit empty state when the window has no logs", async () => {
    mockFetchFor({ list: { ...logListPage("x", null), items: [] } });
    renderPage();
    await waitFor(() => expect(screen.getByText("No logs in this window.")).toBeInTheDocument());
  });

  // ------------------------------------------- ADR-025 item 4 wiring

  it("loading the page reads no message content", async () => {
    // `mockFetchFor` throws on any URL other than discovery and the
    // metadata list, so a content read during load fails this outright
    // rather than being asserted about after the fact.
    const page = logListPage("log-1", null);
    // A PRESENT row is the only one that offers a read at all, so this is
    // the row the "no fetch on load" claim has to be made about.
    page.items[0].body_status = "PRESENT";
    mockFetchFor({ list: page });
    renderPage();
    await waitFor(() => expect(screen.getByText("log-1")).toBeInTheDocument());

    const contentCalls = vi
      .mocked(fetch)
      .mock.calls.filter(([input]) =>
        String(input).match(/\/v0\.1\/ai\/logs\/(content|search)/),
      );
    expect(contentCalls).toEqual([]);
    // The row offers the read instead of performing it.
    expect(screen.getByRole("button", { name: "Show message" })).toBeInTheDocument();
  });

  it("offers message search alongside the metadata table, scoped to the same filters", async () => {
    mockFetchFor({ list: logListPage("log-1", null) });
    renderPage();
    await waitFor(() => expect(screen.getByText("log-1")).toBeInTheDocument());
    await waitFor(() => expect(screen.getByRole("option", { name: "billing-api" })).toBeInTheDocument());

    await userEvent.selectOptions(screen.getByLabelText("Service name"), "billing-api");

    // The search panel sends the SAME resolved filter the metadata list
    // is showing -- the two surfaces cannot disagree about scope.
    vi.mocked(fetch).mockImplementation(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("/v0.1/ai/logs/services")) return jsonResponse(discoveryResponse());
      if (url.includes("/v0.1/ai/logs/list")) return jsonResponse(logListPage("log-1", null));
      if (url.includes("/v0.1/ai/logs/search")) {
        return jsonResponse({
          schema_version: "0.1",
          window: { since: "2026-10-27T00:00:00Z", until: "2026-10-28T00:00:00Z" },
          items: [],
          next_cursor: null,
          scan: { scanned_record_count: 0, scanned_byte_count: 0, exhausted: true },
        });
      }
      throw new Error(`unexpected fetch: ${url}`);
    });
    await userEvent.click(screen.getByRole("button", { name: "Search messages" }));

    await waitFor(() => {
      const searchCall = vi
        .mocked(fetch)
        .mock.calls.filter(([input]) => String(input).includes("/v0.1/ai/logs/search"))
        .at(-1);
      expect(searchCall).toBeDefined();
      const body = JSON.parse(String((searchCall![1] as RequestInit).body));
      expect(body.service_name).toBe("billing-api");
    });
  });

  it("keeps the metadata table usable when a content search fails", async () => {
    vi.mocked(fetch).mockImplementation(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("/v0.1/ai/logs/services")) return jsonResponse(discoveryResponse());
      if (url.includes("/v0.1/ai/logs/list")) return jsonResponse(logListPage("log-1", null));
      if (url.includes("/v0.1/ai/logs/search")) {
        return jsonResponse({ error: { code: "DEPENDENCY_UNAVAILABLE", message: "x" } }, 503);
      }
      throw new Error(`unexpected fetch: ${url}`);
    });
    renderPage();
    await waitFor(() => expect(screen.getByText("log-1")).toBeInTheDocument());

    await userEvent.click(screen.getByRole("button", { name: "Search messages" }));

    await waitFor(() => expect(screen.getByRole("alert")).toHaveTextContent(/temporarily unavailable/));
    // ADR-025 Section 6: "Keep metadata exploration usable during a
    // content-store outage."
    expect(screen.getByText("log-1")).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "View trace" })).toBeInTheDocument();
  });
});
