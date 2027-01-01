import { Check, ChevronDown, ChevronRight, Copy, Send, Sparkles, Terminal } from "lucide-react";
import { useState } from "react";
import type { AIAskResponse } from "../types/api";
import { askCopilot } from "../lib/api";

interface CopilotViewProps {
  apiBase: string;
}

const PRESET_QUESTIONS: string[] = [
  "Why did cart abandonment spike?",
  "Top performing category right now?",
  "What bad records are in quarantine?",
  "Why did revenue drop in the last 5 minutes?",
];

export function CopilotView({ apiBase }: CopilotViewProps) {
  const [questionInput, setQuestionInput] = useState("");
  const [isAsking, setIsAsking] = useState(false);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);
  const [history, setHistory] = useState<AIAskResponse[]>([]);
  const [openSqlIndex, setOpenSqlIndex] = useState<number | null>(0);
  const [copiedIdx, setCopiedIdx] = useState<number | null>(null);

  const runQuestion = async (prompt: string) => {
    const cleaned = prompt.trim();
    if (cleaned.length < 3 || isAsking) {
      return;
    }

    setIsAsking(true);
    setErrorMsg(null);
    try {
      const reply = await askCopilot(apiBase, cleaned);
      setHistory((prev) => [reply, ...prev]);
      setOpenSqlIndex(0);
      setQuestionInput("");
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Failed to query AI Copilot.");
    } finally {
      setIsAsking(false);
    }
  };

  const handleSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    void runQuestion(questionInput);
  };

  const handleCopySql = async (sql: string, idx: number) => {
    try {
      await navigator.clipboard.writeText(sql);
      setCopiedIdx(idx);
      window.setTimeout(() => setCopiedIdx(null), 1500);
    } catch {
      // Clipboard API unavailable in non-HTTPS contexts
    }
  };

  return (
    <div className="space-y-5">
      {/* Query Prompt Box & Presets */}
      <section className="rounded-xl border border-slate-800/90 bg-slate-900/75 p-5">
        <div className="mb-3 flex items-center gap-2">
          <Sparkles className="h-4 w-4 text-sky-400" aria-hidden="true" />
          <h2 className="text-sm font-semibold text-slate-100">
            Ask PulseLake AI Insights Copilot
          </h2>
        </div>
        <p className="mb-4 text-xs text-slate-400">
          Translates natural-language analytics questions into validated read-only DuckDB SQL over
          live Gold &amp; Quarantine Delta Lake tables.
        </p>

        {/* Preset Question Pills */}
        <div className="mb-4 flex flex-wrap gap-2">
          {PRESET_QUESTIONS.map((q) => (
            <button
              key={q}
              type="button"
              disabled={isAsking}
              onClick={() => void runQuestion(q)}
              className="rounded-full border border-slate-700 bg-slate-950/90 px-3 py-1.5 text-xs font-medium text-slate-200 transition hover:border-sky-500/50 hover:bg-slate-800 hover:text-sky-200 disabled:opacity-50"
            >
              {q}
            </button>
          ))}
        </div>

        <form onSubmit={handleSubmit} className="flex flex-col gap-2 sm:flex-row">
          <label htmlFor="copilot-question" className="sr-only">
            Ask a natural language analytics question
          </label>
          <input
            id="copilot-question"
            type="text"
            value={questionInput}
            onChange={(e) => setQuestionInput(e.target.value)}
            placeholder="e.g., Which category has the highest cart abandonment rate?"
            className="flex-1 rounded-xl border border-slate-700 bg-slate-950 px-3.5 py-2.5 text-sm text-slate-100 placeholder:text-slate-500"
          />
          <button
            type="submit"
            disabled={isAsking || questionInput.trim().length < 3}
            className="inline-flex items-center justify-center gap-2 rounded-xl bg-sky-500 px-4 py-2.5 text-sm font-semibold text-slate-950 transition hover:bg-sky-400 disabled:cursor-not-allowed disabled:opacity-50"
          >
            <Send className="h-4 w-4" aria-hidden="true" />
            {isAsking ? "Analyzing..." : "Ask Copilot"}
          </button>
        </form>

        {errorMsg && (
          <div
            role="alert"
            className="mt-3 rounded-lg border border-rose-500/30 bg-rose-500/10 px-3 py-2 text-xs text-rose-200"
          >
            {errorMsg}
          </div>
        )}
      </section>

      {/* Conversation History */}
      {history.length === 0 ? (
        <div className="rounded-xl border border-dashed border-slate-800 bg-slate-900/40 p-8 text-center">
          <Terminal className="mx-auto mb-2 h-6 w-6 text-slate-500" aria-hidden="true" />
          <p className="text-sm font-medium text-slate-300">No queries executed yet</p>
          <p className="mt-1 text-xs text-slate-500">
            Click a preset question above or ask your own question to inspect live SQL + insights.
          </p>
        </div>
      ) : (
        <div className="space-y-4">
          {history.map((item, idx) => {
            const sqlExpanded = openSqlIndex === idx;
            return (
              <article
                key={`${item.question}-${idx}`}
                className="rounded-xl border border-slate-800/90 bg-slate-900/75 p-5 shadow-md"
              >
                <div className="mb-3 flex flex-wrap items-center justify-between gap-2">
                  <h3 className="text-sm font-semibold text-slate-100">{item.question}</h3>
                  <div className="flex flex-wrap items-center gap-2 text-[11px]">
                    <span className="font-mono-tabular rounded-full border border-indigo-500/30 bg-indigo-500/15 px-2.5 py-0.5 font-medium text-indigo-300">
                      {item.provider_used}
                    </span>
                    <span className="font-mono-tabular rounded-full border border-emerald-500/30 bg-emerald-500/10 px-2.5 py-0.5 font-medium text-emerald-300">
                      {item.execution_ms.toFixed(2)} ms
                    </span>
                    <span className="font-mono-tabular rounded-full border border-slate-700 bg-slate-800 px-2.5 py-0.5 text-slate-300">
                      {item.row_count} row(s)
                    </span>
                  </div>
                </div>

                <p className="mb-4 rounded-xl border border-slate-800 bg-slate-950/70 p-3.5 text-sm leading-relaxed text-slate-200">
                  {item.insight}
                </p>

                {/* Collapsible DuckDB SQL */}
                <div className="mb-3">
                  <div className="flex items-center justify-between">
                    <button
                      type="button"
                      aria-expanded={sqlExpanded}
                      onClick={() => setOpenSqlIndex(sqlExpanded ? null : idx)}
                      className="inline-flex items-center gap-1.5 text-xs font-medium text-sky-400 hover:text-sky-300"
                    >
                      {sqlExpanded ? (
                        <ChevronDown className="h-3.5 w-3.5" aria-hidden="true" />
                      ) : (
                        <ChevronRight className="h-3.5 w-3.5" aria-hidden="true" />
                      )}
                      Generated DuckDB SQL
                    </button>

                    {sqlExpanded && (
                      <button
                        type="button"
                        onClick={() => void handleCopySql(item.sql, idx)}
                        className="inline-flex items-center gap-1 rounded-md border border-slate-700 bg-slate-950 px-2 py-1 text-[11px] text-slate-300 hover:text-slate-100"
                      >
                        {copiedIdx === idx ? (
                          <>
                            <Check className="h-3 w-3 text-emerald-400" aria-hidden="true" />
                            Copied
                          </>
                        ) : (
                          <>
                            <Copy className="h-3 w-3" aria-hidden="true" />
                            Copy SQL
                          </>
                        )}
                      </button>
                    )}
                  </div>

                  {sqlExpanded && (
                    <pre className="font-mono-tabular mt-2 overflow-x-auto rounded-xl border border-slate-800 bg-slate-950 p-3.5 text-xs text-sky-200">
                      <code>{item.sql}</code>
                    </pre>
                  )}
                </div>

                {/* Result Table */}
                {item.rows.length > 0 && item.columns.length > 0 && (
                  <div
                    tabIndex={0}
                    role="region"
                    aria-label="Query results"
                    className="max-h-72 overflow-auto rounded-lg border border-slate-800"
                  >
                    <table className="w-full border-collapse text-left text-xs">
                      <thead className="sticky top-0 bg-slate-950 text-[11px] font-semibold tracking-wider text-slate-400 uppercase">
                        <tr className="border-b border-slate-800">
                          {item.columns.map((col) => (
                            <th key={col} scope="col" className="px-3 py-2">
                              {col}
                            </th>
                          ))}
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-slate-800/80">
                        {item.rows.map((row, rIdx) => (
                          <tr key={rIdx} className="bg-slate-950/40 hover:bg-slate-800/40">
                            {item.columns.map((col) => (
                              <td
                                key={col}
                                className="font-mono-tabular whitespace-nowrap px-3 py-2 text-slate-200"
                              >
                                {row[col] === null || row[col] === undefined
                                  ? "null"
                                  : String(row[col])}
                              </td>
                            ))}
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}
              </article>
            );
          })}
        </div>
      )}
    </div>
  );
}
