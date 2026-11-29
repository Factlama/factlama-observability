/**
 * ADR-025 Phase 4 item 4: the explicitly-invoked single-record body read,
 * in the metadata log table's own availability column.
 *
 * `ClaimInteractionPanel.tsx`'s precedent, applied to a log body: nothing
 * is fetched until a person asks for this one record's message, so the
 * metadata table itself remains a metadata-only read that triggers no
 * audited content access at all. The two differences from that panel are
 * both deliberate:
 *
 * - The button exists only when the row's own `body_status` is `PRESENT`.
 *   Offering "Show message" for a redacted, expired, deleted or
 *   not-captured row would invite a read that can only ever be refused,
 *   and the refusal is uniform by design -- so the click would teach the
 *   user nothing the status already says.
 * - The loaded message is dropped when the row's identity changes and on
 *   unmount, so a message never outlives the row it belongs to.
 *
 * The message renders as inert text, exactly as in the search panel:
 * plain React text children, no `dangerouslySetInnerHTML`, no link
 * built from message content, nothing sent anywhere.
 */

import { useEffect, useRef, useState } from "react";

import { readLogContent } from "../api/client";
import type { ContentAvailability } from "../api/types";
import { contentAvailabilityLabel } from "../lib/contentAvailabilityLabel";
import { logContentFailure } from "../lib/logContentError";

type CellState =
  | { phase: "collapsed" }
  | { phase: "loading" }
  | { phase: "failed"; message: string }
  | { phase: "loaded"; body: string };

export function LogMessageCell({
  logId,
  bodyStatus,
  projectId,
  applicationId,
  baseUrl,
  apiKey,
}: {
  logId: string;
  bodyStatus: ContentAvailability;
  projectId: string;
  applicationId: string;
  baseUrl: string;
  apiKey: string;
}) {
  const [state, setState] = useState<CellState>({ phase: "collapsed" });
  const controllerRef = useRef<AbortController | null>(null);

  // A new row, a new scope, or a new credential: abort and forget. The
  // record's own project/application are included because this component
  // is keyed by `log_id` in a list that re-renders as pages change.
  useEffect(() => {
    controllerRef.current?.abort();
    controllerRef.current = null;
    setState({ phase: "collapsed" });
  }, [logId, projectId, applicationId, baseUrl, apiKey]);

  useEffect(() => () => controllerRef.current?.abort(), []);

  async function load() {
    controllerRef.current?.abort();
    const controller = new AbortController();
    controllerRef.current = controller;
    setState({ phase: "loading" });
    try {
      const content = await readLogContent(
        { baseUrl, apiKey },
        { logId, projectId, applicationId },
        controller.signal,
      );
      if (controller.signal.aborted) return;
      setState({ phase: "loaded", body: content.body });
    } catch (error: unknown) {
      if (controller.signal.aborted) return;
      if (error instanceof DOMException && error.name === "AbortError") return;
      const failure = logContentFailure(
        error instanceof Error ? error : new Error(String(error)),
      );
      setState({ phase: "failed", message: failure.message });
    }
  }

  if (bodyStatus !== "PRESENT") {
    return <span className="content-unavailable">{contentAvailabilityLabel(bodyStatus)}</span>;
  }
  if (state.phase === "loading") {
    return <span role="status">Loading message&hellip;</span>;
  }
  if (state.phase === "failed") {
    return (
      <span role="alert" className="content-unavailable">
        {state.message}
      </span>
    );
  }
  if (state.phase === "loaded") {
    return (
      <>
        <span className="log-message">{state.body}</span>{" "}
        <button type="button" onClick={() => setState({ phase: "collapsed" })}>
          Hide
        </button>
      </>
    );
  }
  return (
    <>
      {contentAvailabilityLabel(bodyStatus)}{" "}
      <button type="button" onClick={() => void load()}>
        Show message
      </button>
    </>
  );
}
