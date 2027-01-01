import { AlertOctagon, CheckCircle2, ChevronDown, ChevronRight, Filter, Search, ShieldAlert } from "lucide-react";
import { Fragment, useMemo, useState } from "react";
import type { QuarantineResponse } from "../types/api";
import { formatCurrency, formatNumber, formatShortTimestamp } from "../lib/format";

interface QuarantineViewProps {
  quarantine: QuarantineResponse | null;
  isLoading: boolean;
}

export function QuarantineView({ quarantine, isLoading }: QuarantineViewProps) {
  const [searchQuery, setSearchQuery] = useState("");
  const [selectedReason, setSelectedReason] = useState("all");
  const [expandedRowIdx, setExpandedRowIdx] = useState<number | null>(null);

  const records = quarantine?.recent_records ?? [];
  const breakdown = quarantine?.failure_breakdown ?? [];

  const filteredRecords = useMemo(() => {
    const q = searchQuery.trim().toLowerCase();
    return records.filter((rec) => {
      if (selectedReason !== "all" && rec.failure_reason !== selectedReason) {
        return false;
      }
      if (!q) {
        return true;
      }
      return (
        (rec.event_id ?? "").toLowerCase().includes(q) ||
        (rec.category ?? "").toLowerCase().includes(q) ||
        (rec.event_type ?? "").toLowerCase().includes(q) ||
        rec.failure_reason.toLowerCase().includes(q) ||
        (rec.raw_payload ?? "").toLowerCase().includes(q)
      );
    });
  }, [records, searchQuery, selectedReason]);

  if (isLoading && !quarantine) {
    return (
      <div className="h-64 animate-pulse rounded-xl border border-slate-800 bg-slate-900/60" />
    );
  }

  const topReason = breakdown[0];
  const maxReasonCount = Math.max(...breakdown.map((b) => b.count), 1);

  return (
    <div className="space-y-5">
      {/* Summary Stats */}
      <section aria-label="Quarantine Summary" className="grid grid-cols-1 gap-4 md:grid-cols-3">
        <div className="rounded-xl border border-slate-800/90 border-t-[3px] border-t-rose-500 bg-slate-900/80 p-4">
          <div className="mb-1.5 flex items-center justify-between text-xs font-semibold tracking-wider text-slate-400 uppercase">
            <span>Total Quarantined</span>
            <ShieldAlert className="h-4 w-4 text-rose-400" aria-hidden="true" />
          </div>
          <div className="font-mono-tabular text-2xl font-bold text-slate-50">
            {formatNumber(quarantine?.total_quarantined ?? 0)}
          </div>
          <div className="mt-1 text-xs text-slate-400">
            Invalid payloads diverted from Silver
          </div>
        </div>

        <div className="rounded-xl border border-slate-800/90 border-t-[3px] border-t-amber-500 bg-slate-900/80 p-4">
          <div className="mb-1.5 flex items-center justify-between text-xs font-semibold tracking-wider text-slate-400 uppercase">
            <span>Rules Triggered</span>
            <AlertOctagon className="h-4 w-4 text-amber-400" aria-hidden="true" />
          </div>
          <div className="font-mono-tabular text-2xl font-bold text-slate-50">
            {formatNumber(breakdown.length)}
          </div>
          <div className="mt-1 text-xs text-slate-400">Distinct validation failure classes</div>
        </div>

        <div className="rounded-xl border border-slate-800/90 border-t-[3px] border-t-indigo-500 bg-slate-900/80 p-4">
          <div className="mb-1.5 text-xs font-semibold tracking-wider text-slate-400 uppercase">
            Leading Failure Reason
          </div>
          <div className="font-mono-tabular truncate text-lg font-bold text-rose-300">
            {topReason ? topReason.failure_reason : "None"}
          </div>
          <div className="font-mono-tabular mt-1 text-xs text-slate-400">
            {topReason ? `${formatNumber(topReason.count)} rejected records` : "All records valid"}
          </div>
        </div>
      </section>

      {!quarantine?.has_data ? (
        <div className="rounded-xl border border-emerald-500/25 bg-emerald-500/10 p-6 text-center">
          <CheckCircle2 className="mx-auto mb-2 h-6 w-6 text-emerald-400" aria-hidden="true" />
          <p className="text-sm font-semibold text-emerald-200">
            Zero quarantined records detected so far.
          </p>
        </div>
      ) : (
        <>
          {/* Failure Breakdown Bars */}
          <section
            aria-labelledby="breakdown-heading"
            className="rounded-xl border border-slate-800/90 bg-slate-900/70 p-5"
          >
            <h2 id="breakdown-heading" className="mb-4 text-sm font-semibold text-slate-100">
              Validation Failures by Rule
            </h2>
            <div className="space-y-3">
              {breakdown.map((item) => {
                const widthPct = Math.round((item.count / maxReasonCount) * 100);
                return (
                  <div key={item.failure_reason} className="space-y-1">
                    <div className="flex items-center justify-between text-xs">
                      <span className="font-mono-tabular font-medium text-slate-200">
                        {item.failure_reason}
                      </span>
                      <span className="font-mono-tabular font-semibold text-rose-300">
                        {formatNumber(item.count)}
                      </span>
                    </div>
                    <div className="h-2 w-full overflow-hidden rounded-full bg-slate-800">
                      <div
                        className="h-full rounded-full bg-gradient-to-r from-rose-500 to-amber-500"
                        style={{ width: `${widthPct}%` }}
                      />
                    </div>
                  </div>
                );
              })}
            </div>
          </section>

          {/* Search & Filter + Accessible Responsive Table */}
          <section className="rounded-xl border border-slate-800/90 bg-slate-900/70 p-5">
            <div className="mb-4 flex flex-wrap items-end justify-between gap-3">
              <div>
                <h2 id="quarantine-table-title" className="text-sm font-semibold text-slate-100">
                  Quarantined Event Log
                </h2>
                <p className="text-xs text-slate-400">
                  Showing {formatNumber(filteredRecords.length)} of {formatNumber(records.length)}{" "}
                  recent bad records
                </p>
              </div>

              <div className="flex flex-wrap items-center gap-3">
                <div>
                  <label htmlFor="quarantine-search" className="sr-only">
                    Search quarantined events
                  </label>
                  <div className="relative">
                    <Search
                      className="pointer-events-none absolute top-2.5 left-2.5 h-3.5 w-3.5 text-slate-400"
                      aria-hidden="true"
                    />
                    <input
                      id="quarantine-search"
                      type="search"
                      value={searchQuery}
                      onChange={(e) => setSearchQuery(e.target.value)}
                      placeholder="Filter event ID, category, payload..."
                      className="w-60 rounded-lg border border-slate-700 bg-slate-950 py-1.5 pr-3 pl-8 text-xs text-slate-100 placeholder:text-slate-500"
                    />
                  </div>
                </div>

                <div className="flex items-center gap-1.5">
                  <Filter className="h-3.5 w-3.5 text-slate-400" aria-hidden="true" />
                  <label htmlFor="reason-filter" className="sr-only">
                    Filter by failure reason
                  </label>
                  <select
                    id="reason-filter"
                    value={selectedReason}
                    onChange={(e) => setSelectedReason(e.target.value)}
                    className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100"
                  >
                    <option value="all">All Failure Reasons</option>
                    {breakdown.map((b) => (
                      <option key={b.failure_reason} value={b.failure_reason}>
                        {b.failure_reason} ({b.count})
                      </option>
                    ))}
                  </select>
                </div>
              </div>
            </div>

            <div
              tabIndex={0}
              role="region"
              aria-labelledby="quarantine-table-title"
              className="max-h-[440px] overflow-auto rounded-lg border border-slate-800"
            >
              <table className="w-full min-w-[760px] border-collapse text-left text-xs">
                <caption className="sr-only">
                  Quarantined e-commerce events rejected by Silver layer data quality checks
                </caption>
                <thead className="sticky top-0 z-10 bg-slate-950 text-[11px] font-semibold tracking-wider text-slate-400 uppercase">
                  <tr className="border-b border-slate-800">
                    <th scope="col" className="px-3 py-2.5">
                      Payload
                    </th>
                    <th scope="col" className="px-3 py-2.5">
                      Failure Reason
                    </th>
                    <th scope="col" className="px-3 py-2.5">
                      Event ID
                    </th>
                    <th scope="col" className="px-3 py-2.5">
                      Event Type
                    </th>
                    <th scope="col" className="px-3 py-2.5">
                      Category
                    </th>
                    <th scope="col" className="px-3 py-2.5 text-right">
                      Price
                    </th>
                    <th scope="col" className="px-3 py-2.5">
                      Quarantined At
                    </th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800/80">
                  {filteredRecords.map((rec, idx) => {
                    const isOpen = expandedRowIdx === idx;
                    return (
                      <Fragment key={`${rec.event_id ?? "null"}-${idx}`}>
                        <tr className="bg-slate-900/40 transition hover:bg-slate-800/50">
                          <td className="px-3 py-2.5">
                            <button
                              type="button"
                              aria-expanded={isOpen}
                              aria-label={`Toggle raw payload for event ${rec.event_id ?? idx}`}
                              onClick={() => setExpandedRowIdx(isOpen ? null : idx)}
                              className="inline-flex items-center gap-1 rounded border border-slate-700 bg-slate-800/80 px-1.5 py-0.5 text-[11px] text-slate-200 hover:bg-slate-700"
                            >
                              {isOpen ? (
                                <ChevronDown className="h-3 w-3" aria-hidden="true" />
                              ) : (
                                <ChevronRight className="h-3 w-3" aria-hidden="true" />
                              )}
                              JSON
                            </button>
                          </td>
                          <td className="px-3 py-2.5">
                            <span className="inline-flex items-center gap-1.5 rounded-full border border-rose-500/35 bg-rose-500/15 px-2.5 py-0.5 text-[11px] font-semibold text-rose-200">
                              <AlertOctagon className="h-3 w-3 text-rose-400" aria-hidden="true" />
                              {rec.failure_reason}
                            </span>
                          </td>
                          <td className="font-mono-tabular px-3 py-2.5 text-slate-200">
                            {rec.event_id ?? <span className="text-slate-500">null</span>}
                          </td>
                          <td className="font-mono-tabular px-3 py-2.5 text-slate-300">
                            {rec.event_type || <span className="text-slate-500">empty</span>}
                          </td>
                          <td className="px-3 py-2.5 text-slate-300">{rec.category ?? "—"}</td>
                          <td className="font-mono-tabular px-3 py-2.5 text-right text-slate-200">
                            {rec.price !== null && rec.price !== undefined
                              ? formatCurrency(rec.price)
                              : "null"}
                          </td>
                          <td className="font-mono-tabular px-3 py-2.5 text-slate-400">
                            {formatShortTimestamp(rec.quarantined_at)}
                          </td>
                        </tr>
                        {isOpen && (
                          <tr className="bg-slate-950/80">
                            <td colSpan={7} className="px-4 py-3">
                              <pre className="font-mono-tabular overflow-x-auto rounded-lg border border-slate-800 bg-slate-950 p-3 text-[11px] text-slate-300">
                                {rec.raw_payload ?? "{}"}
                              </pre>
                            </td>
                          </tr>
                        )}
                      </Fragment>
                    );
                  })}
                  {filteredRecords.length === 0 && (
                    <tr>
                      <td colSpan={7} className="px-4 py-8 text-center text-xs text-slate-400">
                        No quarantined records match your filter.
                      </td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
          </section>
        </>
      )}
    </div>
  );
}
