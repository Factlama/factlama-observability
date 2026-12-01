/**
 * ADR-025 Phase 4 item 4: how a log-content failure is presented.
 *
 * `docs/dashboard.md` requires five outcomes to read differently:
 * disabled capture, access denial, a partial scan, a complete no-match
 * result, and a dependency outage. The last three are SUCCESSES
 * (`LogSearchResponse.scan`/`items` carry them) and are handled where
 * results are rendered; this module covers the two failures plus the
 * outage, which is the one case a user can act on by retrying.
 *
 * The server's own message is surfaced verbatim for a denial, and that is
 * a deliberate decision rather than laziness. `query/api/app.py`'s
 * `_CONTENT_SEARCH_DENIAL_STATUS`/`_CONTENT_READ_DENIAL_STATUS` are
 * closed vocabularies: every denial message is one of a handful of fixed
 * strings that names a CATEGORY and never a scope, a record, a count, an
 * availability state or an expiry time. Those strings are precisely what
 * makes "you may not read log content" distinguishable from "content is
 * not readable under the current capture policy" -- the two outcomes the
 * dashboard spec requires be distinguished. Re-deriving a label here from
 * the status code alone would collapse them back into one, and inventing
 * richer text would be inventing detail the server did not send.
 */

import { ApiError } from "../api/errors";

export interface LogContentFailure {
  /** `"denied"` is terminal for this credential; `"unavailable"` is
   * retryable, which is the only distinction a user can act on. */
  kind: "denied" | "unauthenticated" | "unavailable";
  message: string;
}

export function logContentFailure(error: Error): LogContentFailure {
  if (error instanceof ApiError) {
    if (error.kind === "forbidden") {
      // The server's bounded category message -- see this module's
      // docstring for why it is shown rather than replaced.
      return { kind: "denied", message: error.message };
    }
    if (error.kind === "unauthenticated") {
      return {
        kind: "unauthenticated",
        message: "This API key was not accepted -- check the connection settings.",
      };
    }
    if (error.kind === "not_found") {
      // The content routes' single uniform "no readable content" answer,
      // which deliberately covers an absent record, an out-of-scope one,
      // an expired body and an undecryptable row alike.
      return { kind: "denied", message: "No readable message content for this log record." };
    }
  }
  return {
    kind: "unavailable",
    message: "Log message content is temporarily unavailable -- try again.",
  };
}
