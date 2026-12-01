/**
 * ADR-025 Phase 4 item 4: the explicitly-invoked single-record body read
 * in the metadata table's availability column.
 *
 * The central claim here is a negative one -- rendering the log table
 * must not read any message -- so the "no fetch" assertions are the point
 * of the file, not filler around the happy path.
 */

import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { LogMessageCell } from "./LogMessageCell";

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

function renderCell(overrides: Partial<Parameters<typeof LogMessageCell>[0]> = {}) {
  const props = {
    logId: "log-1",
    bodyStatus: "PRESENT" as const,
    projectId: "p1",
    applicationId: "a1",
    baseUrl: "",
    apiKey: "test-key",
    ...overrides,
  };
  const view = render(<LogMessageCell {...props} />);
  return {
    ...view,
    rerenderWith: (next: Partial<typeof props>) =>
      view.rerender(<LogMessageCell {...props} {...next} />),
  };
}

describe("LogMessageCell", () => {
  beforeEach(() => {
    vi.stubGlobal("fetch", vi.fn());
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it("reads nothing on render -- the metadata table stays a metadata-only read", () => {
    renderCell();
    expect(fetch).not.toHaveBeenCalled();
    expect(screen.getByRole("button", { name: "Show message" })).toBeInTheDocument();
  });

  it("offers no read for a body that is not PRESENT", () => {
    renderCell({ bodyStatus: "REDACTED" });
    expect(screen.getByText("Redacted")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Show message" })).not.toBeInTheDocument();
    expect(fetch).not.toHaveBeenCalled();
  });

  it("reads the body on click, by POST with no-store, and renders it as inert text", async () => {
    const hostile = '<script>alert(1)</script> literal';
    vi.mocked(fetch).mockImplementation(async () =>
      jsonResponse({ schema_version: "0.1", log_id: "log-1", body: hostile }),
    );
    renderCell();

    await userEvent.click(screen.getByRole("button", { name: "Show message" }));

    const rendered = await screen.findByText(hostile);
    expect(rendered.textContent).toBe(hostile);
    expect(rendered.querySelector("script")).toBeNull();
    const [input, init] = vi.mocked(fetch).mock.calls[0];
    expect(String(input)).toBe("/v0.1/ai/logs/content");
    expect((init as RequestInit).method).toBe("POST");
    expect((init as RequestInit).cache).toBe("no-store");
    // The record's own scope is sent, so the server authorizes this exact
    // record rather than the credential's whole ceiling.
    expect(JSON.parse(String((init as RequestInit).body))).toEqual({
      log_id: "log-1",
      project_id: "p1",
      application_id: "a1",
    });
  });

  it("hides a loaded message again on request", async () => {
    vi.mocked(fetch).mockImplementation(async () =>
      jsonResponse({ schema_version: "0.1", log_id: "log-1", body: "the message" }),
    );
    renderCell();

    await userEvent.click(screen.getByRole("button", { name: "Show message" }));
    await screen.findByText("the message");
    await userEvent.click(screen.getByRole("button", { name: "Hide" }));

    expect(screen.queryByText("the message")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Show message" })).toBeInTheDocument();
  });

  it("shows one uniform bounded answer for an unreadable record", async () => {
    vi.mocked(fetch).mockImplementation(async () =>
      jsonResponse({ error: { code: "NOT_FOUND", message: "no readable log message content for this log_id" } }, 404),
    );
    renderCell();

    await userEvent.click(screen.getByRole("button", { name: "Show message" }));

    await waitFor(() =>
      expect(screen.getByRole("alert")).toHaveTextContent("No readable message content for this log record."),
    );
  });

  it("shows the server's bounded denial message when content reads are not permitted", async () => {
    vi.mocked(fetch).mockImplementation(async () =>
      jsonResponse(
        { error: { code: "FORBIDDEN", message: "log message content is not readable under the current capture policy" } },
        403,
      ),
    );
    renderCell();

    await userEvent.click(screen.getByRole("button", { name: "Show message" }));

    await waitFor(() =>
      expect(screen.getByRole("alert")).toHaveTextContent(/not readable under the current capture policy/),
    );
  });

  it("drops a loaded message when the credential or the row changes", async () => {
    vi.mocked(fetch).mockImplementation(async () =>
      jsonResponse({ schema_version: "0.1", log_id: "log-1", body: "the message" }),
    );
    const { rerenderWith } = renderCell();

    await userEvent.click(screen.getByRole("button", { name: "Show message" }));
    await screen.findByText("the message");

    rerenderWith({ apiKey: "another-key" });
    expect(screen.queryByText("the message")).not.toBeInTheDocument();

    await userEvent.click(screen.getByRole("button", { name: "Show message" }));
    await screen.findByText("the message");
    rerenderWith({ logId: "log-2" });
    expect(screen.queryByText("the message")).not.toBeInTheDocument();
  });
});
