/**
 * OBS-08 shell + navigation. `docs/LOW_LEVEL_IMPLEMENTATION.md` names
 * `/overview`, `/requests`, `/requests/:traceId`, `/reliability`,
 * `/models` as the target route set. `/overview` (`OverviewPage`),
 * `/requests` (`RequestsPage` -- `GET /v0.1/ai/requests`, one row per
 * span, the true top-level request list), an `/evaluations` list+detail
 * pair (one row per *evaluation*, not per request -- see
 * `EvaluationsListPage.tsx`'s own docstring for why that is a separate
 * page, not what `/requests` itself renders), `/trace`
 * (`docs/LOW_LEVEL_IMPLEMENTATION.md`'s `/requests/:traceId`, under a
 * clearer top-level name since it is a direct trace_id lookup, not
 * nested under the requests list), `/reliability` (`ReliabilityPage`),
 * and `/models` (`ModelsPage`). `/logs` (`LogsPage`, ADR-025 Phase 4 item
 * 1, `POST /v0.1/ai/logs/list`) added after that original set -- one row
 * per stored log record, metadata only.
 *
 * Semantic HTML, keyboard-operable nav (`docs/dashboard.md`: "Use
 * semantic HTML and keyboard-operable tables/filters"): a plain `<nav>`
 * of `<NavLink>`s, every one a real focusable anchor-rendered element.
 * The icon markup below is `aria-hidden` and decorative only -- it never
 * changes a link's accessible name, which stays exactly `label`.
 */

import type { ReactNode } from "react";
import { NavLink, Outlet } from "react-router-dom";

function Icon({ children }: { children: ReactNode }) {
  return (
    <svg viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.4" aria-hidden="true">
      {children}
    </svg>
  );
}

const NAV_ITEMS: { to: string; label: string; icon: ReactNode }[] = [
  {
    to: "/overview",
    label: "Overview",
    icon: (
      <Icon>
        <rect x="1.5" y="2" width="5.5" height="5.5" rx="1" />
        <rect x="9" y="2" width="5.5" height="8.5" rx="1" />
        <rect x="1.5" y="9.5" width="5.5" height="4.5" rx="1" />
      </Icon>
    ),
  },
  {
    to: "/requests",
    label: "Requests",
    icon: (
      <Icon>
        <path d="M2 3.5h12M2 8h12M2 12.5h8" strokeLinecap="round" />
      </Icon>
    ),
  },
  {
    to: "/logs",
    label: "Logs",
    icon: (
      <Icon>
        <path d="M3 3.5h10M3 7h10M3 10.5h6" strokeLinecap="round" />
      </Icon>
    ),
  },
  {
    to: "/evaluations",
    label: "Evaluations",
    icon: (
      <Icon>
        <path d="M3 8.5l3 3 7-7" strokeLinecap="round" strokeLinejoin="round" />
      </Icon>
    ),
  },
  {
    to: "/trace",
    label: "Trace Explorer",
    icon: (
      <Icon>
        <circle cx="7" cy="7" r="4.5" />
        <path d="M10.3 10.3L14 14" strokeLinecap="round" />
      </Icon>
    ),
  },
  {
    to: "/reliability",
    label: "Reliability",
    icon: (
      <Icon>
        <path d="M8 1.5l5.5 2v4c0 4-2.5 6-5.5 7-3-1-5.5-3-5.5-7v-4z" strokeLinejoin="round" />
      </Icon>
    ),
  },
  {
    to: "/models",
    label: "Models",
    icon: (
      <Icon>
        <circle cx="4.5" cy="4.5" r="2" />
        <circle cx="11.5" cy="4.5" r="2" />
        <circle cx="8" cy="11.5" r="2" />
        <path d="M6 5.8L7 10M10 5.8L9 10" />
      </Icon>
    ),
  },
];

const SETTINGS_ITEM = {
  to: "/settings",
  label: "Settings",
  icon: (
    <Icon>
      <circle cx="8" cy="8" r="2.2" />
      <path d="M8 1.8v1.6M8 12.6v1.6M2.6 8H4.2M11.8 8h1.6M4.3 4.3l1.1 1.1M10.6 10.6l1.1 1.1M11.7 4.3l-1.1 1.1M5.4 10.6l-1.1 1.1" strokeLinecap="round" />
    </Icon>
  ),
};

export function AppShell() {
  return (
    <div className="app-shell">
      <header>
        <span className="brand-mark" aria-hidden="true">
          FL
        </span>
        <h1>FactLama Observability</h1>
        <span className="env-chip">AI-native dashboard</span>
      </header>
      <nav aria-label="Primary">
        <div className="nav-group-label">Monitoring</div>
        <ul>
          {NAV_ITEMS.map((item) => (
            <li key={item.to}>
              <NavLink to={item.to} className={({ isActive }) => (isActive ? "active" : "")}>
                {item.icon}
                {item.label}
              </NavLink>
            </li>
          ))}
        </ul>
        <div className="nav-divider" role="separator" />
        <ul>
          <li>
            <NavLink to={SETTINGS_ITEM.to} className={({ isActive }) => (isActive ? "active" : "")}>
              {SETTINGS_ITEM.icon}
              {SETTINGS_ITEM.label}
            </NavLink>
          </li>
        </ul>
      </nav>
      <main>
        <Outlet />
      </main>
    </div>
  );
}
