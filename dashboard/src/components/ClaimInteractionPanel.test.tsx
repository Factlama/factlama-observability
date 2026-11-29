/**
 * ADR-024 Phase 6 acceptance evidence #6: "Adversarial content, unsafe
 * links, oversized fields and redaction-invalidated locators are tested
 * in the chosen UI. Content is not executed, fetched automatically, sent
 * to a model or leaked through logs, analytics, URLs or browser
 * persistence."
 */

import { render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { ApiConfigProvider } from "../lib/apiConfig";
import { ClaimInteractionPanel } from "./ClaimInteractionPanel";

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

function renderPanel() {
  return render(
    <ApiConfigProvider>
      <ClaimInteractionPanel evaluationId="eval-1" claimId="c1" />
    </ApiConfigProvider>,
  );
}

const BASE_SNAPSHOT = {
  snapshot_id: "snap-1",
  capture_version: "1",
  capture_mode: "FULL",
  captured_at: "2026-11-22T00:00:00Z",
  claim_text_status: "PRESENT",
  claim_text: "Acme was founded in 2018.",
  attempts: [],
  final_verdict: "SUPPORTED",
  final_evidence_ids_status: "PRESENT",
  final_evidence_ids: ["doc-1"],
  caller_citations_status: "PRESENT",
  caller_citations: [],
};

describe("ClaimInteractionPanel", () => {
  beforeEach(() => {
    window.localStorage.setItem("factlama.dashboard.apiKey", "test-key");
    vi.stubGlobal("fetch", vi.fn());
  });

  afterEach(() => {
    window.localStorage.clear();
    vi.unstubAllGlobals();
  });

  it("renders present claim text", async () => {
    vi.mocked(fetch).mockResolvedValue(jsonResponse(BASE_SNAPSHOT));

    renderPanel();

    await waitFor(() =>
      expect(screen.getByText("Acme was founded in 2018.")).toBeInTheDocument(),
    );
  });

  it("renders a truthful label for a non-PRESENT status, never a blank field", async () => {
    vi.mocked(fetch).mockResolvedValue(
      jsonResponse({ ...BASE_SNAPSHOT, claim_text_status: "REDACTED", claim_text: null }),
    );

    renderPanel();

    await waitFor(() => expect(screen.getByText("Redacted")).toBeInTheDocument());
    expect(screen.queryByText("Acme was founded in 2018.")).not.toBeInTheDocument();
  });

  it("distinguishes DELETED from NOT_CAPTURED rather than collapsing both to blank", async () => {
    vi.mocked(fetch).mockResolvedValue(
      jsonResponse({ ...BASE_SNAPSHOT, final_evidence_ids_status: "DELETED", final_evidence_ids: null }),
    );

    renderPanel();

    await waitFor(() => expect(screen.getByText("Deleted")).toBeInTheDocument());
  });

  it("renders a generic denial message for a 404, never revealing why", async () => {
    vi.mocked(fetch).mockResolvedValue(
      jsonResponse(
        { schema_version: "0.1", error: { code: "NOT_FOUND", message: "not found" } },
        404,
      ),
    );

    renderPanel();

    await waitFor(() =>
      expect(
        screen.getByText("Investigation content is not available for this claim."),
      ).toBeInTheDocument(),
    );
  });

  it("renders a distinct, generic unavailable message for a 503", async () => {
    vi.mocked(fetch).mockResolvedValue(
      jsonResponse(
        {
          schema_version: "0.1",
          error: { code: "DEPENDENCY_UNAVAILABLE", message: "content temporarily unavailable" },
        },
        503,
      ),
    );

    renderPanel();

    await waitFor(() =>
      expect(
        screen.getByText("Investigation content is temporarily unavailable -- try again."),
      ).toBeInTheDocument(),
    );
  });

  it("renders adversarial, script-shaped content as inert text, never executed", async () => {
    const marker = "<img src=x onerror=alert(1)>ADVERSARIAL_SENTINEL";
    vi.mocked(fetch).mockResolvedValue(jsonResponse({ ...BASE_SNAPSHOT, claim_text: marker }));

    const { container } = renderPanel();

    await waitFor(() => expect(screen.getByText(marker)).toBeInTheDocument());
    expect(container.querySelector("img")).toBeNull();
    expect(container.querySelector("script")).toBeNull();
  });

  it("renders a source_uri as a link with a safe rel attribute, never auto-navigated", async () => {
    vi.mocked(fetch).mockResolvedValue(
      jsonResponse({
        ...BASE_SNAPSHOT,
        attempts: [
          {
            attempt_id: "att-1",
            verdict: "SUPPORTED",
            evidence_sent_status: "PRESENT",
            evidence_sent: [
              {
                evidence_id: "doc-1",
                status: "PRESENT",
                evidence: {
                  evidence_id: "doc-1",
                  content: "Evidence text.",
                  source_uri: "https://example.test/doc",
                },
              },
            ],
            evidence_cited_status: "NOT_CAPTURED",
            evidence_cited_ids: null,
          },
        ],
      }),
    );

    renderPanel();

    const link = await screen.findByRole("link", { name: "source" });
    expect(link).toHaveAttribute("href", "https://example.test/doc");
    expect(link).toHaveAttribute("rel", "noopener noreferrer");
    // Rendering the link alone must never itself fetch the target --
    // the only network call this panel makes is the one `useQuery`
    // already issued for the snapshot itself.
    expect(vi.mocked(fetch)).toHaveBeenCalledTimes(1);
  });

  it("renders a non-http(s) source_uri as inert text, never a clickable link", async () => {
    vi.mocked(fetch).mockResolvedValue(
      jsonResponse({
        ...BASE_SNAPSHOT,
        attempts: [
          {
            attempt_id: "att-1",
            verdict: "SUPPORTED",
            evidence_sent_status: "PRESENT",
            evidence_sent: [
              {
                evidence_id: "doc-1",
                status: "PRESENT",
                evidence: {
                  evidence_id: "doc-1",
                  content: "Evidence text.",
                  source_uri: "file:///etc/passwd",
                },
              },
            ],
            evidence_cited_status: "NOT_CAPTURED",
            evidence_cited_ids: null,
          },
        ],
      }),
    );

    renderPanel();

    await waitFor(() => expect(screen.getByText("Evidence text.")).toBeInTheDocument());
    expect(screen.queryByRole("link", { name: "source" })).toBeNull();
    expect(screen.getByText("file:///etc/passwd")).toBeInTheDocument();
  });

  it("renders oversized claim text without failing", async () => {
    const oversized = "x".repeat(65536);
    vi.mocked(fetch).mockResolvedValue(jsonResponse({ ...BASE_SNAPSHOT, claim_text: oversized }));

    renderPanel();

    await waitFor(() => expect(screen.getByText(oversized)).toBeInTheDocument());
  });

  it("renders a citation with an unavailable locator by its label, not a blank locator", async () => {
    vi.mocked(fetch).mockResolvedValue(
      jsonResponse({
        ...BASE_SNAPSHOT,
        caller_citations: [
          {
            citation_id: "cit-1",
            evidence_id: "doc-1",
            locator_status: "NOT_CAPTURED",
            locator: null,
          },
        ],
      }),
    );

    renderPanel();

    await waitFor(() => expect(screen.getByText("cit-1")).toBeInTheDocument());
    expect(screen.getByText("Not captured")).toBeInTheDocument();
  });

  it("renders a present, json-path-only locator rather than a blank one", async () => {
    vi.mocked(fetch).mockResolvedValue(
      jsonResponse({
        ...BASE_SNAPSHOT,
        caller_citations: [
          {
            citation_id: "cit-1",
            evidence_id: "doc-1",
            locator_status: "PRESENT",
            locator: { json_path: "$.answer.sources[0]" },
          },
        ],
      }),
    );

    renderPanel();

    await waitFor(() => expect(screen.getByText("cit-1")).toBeInTheDocument());
    expect(screen.getByText("$.answer.sources[0]")).toBeInTheDocument();
  });

  it("never passes a content value to console.log/warn/error", async () => {
    const sentinel = "CONSOLE_LEAK_SENTINEL";
    vi.mocked(fetch).mockResolvedValue(jsonResponse({ ...BASE_SNAPSHOT, claim_text: sentinel }));
    const logSpy = vi.spyOn(console, "log");
    const warnSpy = vi.spyOn(console, "warn");
    const errorSpy = vi.spyOn(console, "error");

    renderPanel();

    await waitFor(() => expect(screen.getByText(sentinel)).toBeInTheDocument());
    for (const spy of [logSpy, warnSpy, errorSpy]) {
      for (const call of spy.mock.calls) {
        expect(call.join(" ")).not.toContain(sentinel);
      }
    }
  });

  it("never writes snapshot content to localStorage or sessionStorage", async () => {
    const sentinel = "STORAGE_LEAK_SENTINEL";
    vi.mocked(fetch).mockResolvedValue(jsonResponse({ ...BASE_SNAPSHOT, claim_text: sentinel }));

    renderPanel();

    await waitFor(() => expect(screen.getByText(sentinel)).toBeInTheDocument());
    const allLocalStorage = Object.values(window.localStorage).join(" ");
    const allSessionStorage = Object.values(window.sessionStorage).join(" ");
    expect(allLocalStorage).not.toContain(sentinel);
    expect(allSessionStorage).not.toContain(sentinel);
  });
});
