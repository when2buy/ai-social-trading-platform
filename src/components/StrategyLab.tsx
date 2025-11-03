"use client";

import { FormEvent, useMemo, useState } from "react";

type ConversationTurn = {
  id: string;
  role: "user" | "ai";
  message: string;
};

const initialTurns: ConversationTurn[] = [
  {
    id: "turn-1",
    role: "ai",
    message:
      "AI Quant Analyst ready. Describe the market, asset universe, or signals you want instrumented.",
  },
  {
    id: "turn-2",
    role: "user",
    message: "I want a momentum strategy on SPY with volatility targeting.",
  },
  {
    id: "turn-3",
    role: "ai",
    message:
      "Data report generated: Base momentum framework created with ATR-based risk controls. Backtest is loaded in the center panel.",
  },
];

const metrics = [
  { label: "Sharpe Ratio", value: "1.84" },
  { label: "Max Drawdown", value: "-9.4%" },
  { label: "Win Rate", value: "57.2%" },
  { label: "Calmar Ratio", value: "0.92" },
];

const chartSeries = [100, 103, 104, 108, 111, 115, 113, 118, 121, 125];

export function StrategyLab() {
  const [turns, setTurns] = useState(initialTurns);
  const [input, setInput] = useState("");
  const [isModalOpen, setIsModalOpen] = useState(false);
  const [strategyName, setStrategyName] = useState("");
  const [description, setDescription] = useState("");
  const [monthlyPrice, setMonthlyPrice] = useState("50");

  const chartPath = useMemo(() => {
    const width = 640;
    const height = 280;
    const max = Math.max(...chartSeries);
    const min = Math.min(...chartSeries);
    const span = max - min || 1;

    const path = chartSeries
      .map((point, index) => {
        const x = (index / (chartSeries.length - 1 || 1)) * (width - 20) + 10;
        const y = height - ((point - min) / span) * (height - 20) - 10;
        return `${index === 0 ? "M" : "L"} ${x} ${y}`;
      })
      .join(" ");

    return { path, height, width };
  }, []);

  function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!input.trim()) return;

    const userTurn: ConversationTurn = {
      id: crypto.randomUUID(),
      role: "user",
      message: input.trim(),
    };

    const aiTurn: ConversationTurn = {
      id: crypto.randomUUID(),
      role: "ai",
      message: `Data update: Strategy notebook extended with parameters "${input.trim()}". Backtest refresh triggered.`,
    };

    setTurns((prev) => [...prev, userTurn, aiTurn]);
    setInput("");
  }

  function handleDeploy(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    console.info("Strategy ready for marketplace review", {
      strategyName,
      description,
      monthlyPrice,
    });
    setIsModalOpen(false);
  }

  return (
    <section className="flex h-full min-h-[720px] flex-col gap-8">
      <header className="relative overflow-hidden rounded-3xl border border-white/10 bg-gradient-to-br from-[#1d2e55]/70 via-[#0f1933]/85 to-[#050a1b] p-8 shadow-[0_30px_80px_rgba(4,12,32,0.55)]">
        <div className="absolute inset-0 bg-[radial-gradient(circle_at_95%_5%,rgba(0,209,193,0.18),transparent_55%)]" />
        <div className="relative space-y-4">
          <p className="section-heading text-[#96c7ff]">Strategy Lab</p>
          <h2 className="text-3xl font-semibold text-gray-100">
            AI-Assisted Strategy IDE
          </h2>
          <p className="max-w-2xl text-sm text-gray-300">
            Collaborate with the AI Quant Analyst to mature your strategy code,
            inspect objective telemetry, and deploy to the marketplace with
            compliance-locked pricing controls.
          </p>
        </div>
      </header>

      <div className="grid flex-1 grid-cols-1 gap-8 xl:grid-cols-[320px_minmax(0,1fr)_320px]">
        <aside className="glass-surface flex flex-col overflow-hidden rounded-3xl">
          <div className="border-b border-white/10 px-6 py-5">
            <h3 className="text-sm font-semibold text-gray-100">
              AI Quant Analyst
            </h3>
            <p className="text-xs text-gray-400">
              Provide explicit instructions. Responses remain data reports only.
            </p>
          </div>
          <div className="flex-1 space-y-4 overflow-y-auto px-6 py-5 text-sm">
            {turns.map((turn) => (
              <div
                key={turn.id}
                className={`rounded-2xl border border-white/10 p-4 leading-relaxed shadow-inner shadow-black/20 ${
                  turn.role === "ai"
                    ? "bg-[rgba(74,137,247,0.12)] text-[#d0dcff]"
                    : "bg-[rgba(7,13,28,0.75)] text-gray-100"
                }`}
              >
                <p className="mb-2 text-[11px] uppercase tracking-[0.35em] text-gray-500">
                  {turn.role === "ai" ? "AI Data Analyst" : "Creator Input"}
                </p>
                <p>{turn.message}</p>
              </div>
            ))}
          </div>
          <form
            onSubmit={handleSubmit}
            className="border-t border-white/10 px-6 py-5 backdrop-blur"
          >
            <label htmlFor="lab-chat" className="sr-only">
              Describe your strategy update
            </label>
            <textarea
              id="lab-chat"
              value={input}
              onChange={(event) => setInput(event.target.value)}
              placeholder="Describe the adjustments you want (e.g., add RSI filter, lower risk)..."
              className="h-28 w-full resize-none rounded-2xl border border-white/10 bg-[rgba(8,14,28,0.85)] p-3 text-sm text-gray-100 placeholder:text-gray-500 focus:border-[#4A89F7]/60 focus:outline-none"
            />
            <button
              type="submit"
              className="mt-4 w-full rounded-2xl border border-[#4A89F7]/60 bg-[#4A89F7]/20 px-4 py-3 text-sm font-semibold text-[#d5e1ff] transition hover:border-[#4A89F7]/80 hover:text-white"
            >
              Send to AI Quant Analyst
            </button>
          </form>
        </aside>

        <section className="glass-surface relative overflow-hidden rounded-3xl p-8">
          <div className="absolute inset-0 bg-[radial-gradient(circle_at_20%_20%,rgba(0,209,193,0.18),transparent_55%)]" />
          <header className="relative mb-6 flex flex-wrap items-center justify-between gap-4">
            <div>
              <p className="section-heading text-[#7fa8ff]">
                Visual Backtest
              </p>
              <p className="text-lg font-semibold text-gray-100">
                Equity Curve (2019 — Today)
              </p>
            </div>
            <span className="rounded-full border border-white/15 bg-[rgba(6,12,28,0.75)] px-4 py-2 text-xs font-semibold uppercase tracking-[0.3em] text-gray-300">
              Auto sync
            </span>
          </header>
          <div className="relative h-full min-h-[320px] overflow-hidden rounded-2xl border border-white/10 bg-[linear-gradient(140deg,rgba(5,12,30,0.9),rgba(12,23,49,0.95))]">
            <svg
              viewBox={`0 0 ${chartPath.width} ${chartPath.height}`}
              className="h-full w-full"
            >
              <defs>
                <linearGradient id="equityGradient" x1="0" x2="0" y1="0" y2="1">
                  <stop offset="0%" stopColor="#00D1C1" stopOpacity="0.6" />
                  <stop offset="100%" stopColor="#00D1C1" stopOpacity="0.05" />
                </linearGradient>
              </defs>
              <path
                d={`${chartPath.path}`}
                fill="none"
                stroke="#00D1C1"
                strokeWidth={3}
                strokeLinecap="round"
              />
              <path
                d={`${chartPath.path} L ${chartPath.width - 10} ${
                  chartPath.height - 10
                } L 10 ${chartPath.height - 10} Z`}
                fill="url(#equityGradient)"
                opacity={0.45}
              />
            </svg>
          </div>
        </section>

        <aside className="glass-surface flex flex-col gap-6 rounded-3xl p-8">
          <div>
            <p className="section-heading text-[#8ba3d9]">Data &amp; Deploy</p>
            <p className="text-xl font-semibold text-gray-100">
              Performance Summary
            </p>
            <p className="mt-2 text-sm text-gray-300">
              Objective metrics only. Export reports to share with subscribers.
            </p>
          </div>
          <dl className="grid grid-cols-2 gap-4 text-sm">
            {metrics.map((metric) => (
              <div
                key={metric.label}
                className="rounded-2xl border border-white/10 bg-[rgba(8,14,28,0.75)] p-5 shadow-inner shadow-black/20"
              >
                <dt className="text-xs uppercase tracking-[0.35em] text-gray-500">
                  {metric.label}
                </dt>
                <dd className="mt-2 text-xl font-semibold text-gray-100">
                  {metric.value}
                </dd>
              </div>
            ))}
          </dl>
          <button
            type="button"
            onClick={() => setIsModalOpen(true)}
            className="w-full rounded-2xl border border-[#00D1C1]/50 bg-[#00D1C1]/20 px-4 py-3 text-sm font-semibold text-[#00f6e5] shadow-[0_18px_45px_rgba(0,209,193,0.2)] transition hover:border-[#00D1C1]/70 hover:text-white"
          >
            🚀 Deploy to Marketplace
          </button>
        </aside>
      </div>

      {isModalOpen && (
        <div className="fixed inset-0 z-30 flex items-center justify-center bg-[rgba(1,4,12,0.82)] p-6 backdrop-blur-xl">
          <form
            onSubmit={handleDeploy}
            className="w-full max-w-lg rounded-3xl border border-white/10 bg-[rgba(8,15,32,0.92)] p-8 shadow-[0_45px_110px_rgba(2,8,20,0.65)] backdrop-blur-2xl"
          >
            <h3 className="text-xl font-semibold text-gray-100">
              Publish Strategy to Marketplace
            </h3>
            <p className="mt-2 text-sm text-gray-400">
              All publishing options are flat-fee subscriptions. No performance
              fees or recommendations.
            </p>
            <label className="mt-6 block text-sm text-gray-400" htmlFor="name">
              Strategy Name
              <input
                id="name"
                value={strategyName}
                onChange={(event) => setStrategyName(event.target.value)}
                required
                className="mt-2 w-full rounded-2xl border border-white/10 bg-[rgba(5,10,22,0.8)] p-3 text-gray-100 focus:border-[#00D1C1]/60 focus:outline-none"
              />
            </label>
            <label
              className="mt-4 block text-sm text-gray-400"
              htmlFor="description"
            >
              Description
              <textarea
                id="description"
                value={description}
                onChange={(event) => setDescription(event.target.value)}
                required
                rows={4}
                className="mt-2 w-full rounded-2xl border border-white/10 bg-[rgba(5,10,22,0.8)] p-3 text-gray-100 focus:border-[#00D1C1]/60 focus:outline-none"
              />
            </label>
            <label
              className="mt-4 block text-sm text-gray-400"
              htmlFor="monthlyPrice"
            >
              Set Monthly Subscription Price ($)
              <input
                id="monthlyPrice"
                type="number"
                min="5"
                step="1"
                value={monthlyPrice}
                onChange={(event) => setMonthlyPrice(event.target.value)}
                required
                className="mt-2 w-full rounded-2xl border border-white/10 bg-[rgba(5,10,22,0.8)] p-3 text-gray-100 focus:border-[#00D1C1]/60 focus:outline-none"
              />
            </label>
            <div className="mt-6 flex gap-3">
              <button
                type="submit"
                className="flex-1 rounded-2xl border border-[#00D1C1]/60 bg-[#00D1C1]/20 px-4 py-3 text-sm font-semibold text-[#00f6e5] transition hover:border-[#00D1C1]/80 hover:text-white"
              >
                Confirm Deploy
              </button>
              <button
                type="button"
                onClick={() => setIsModalOpen(false)}
                className="flex-1 rounded-2xl border border-white/15 px-4 py-3 text-sm font-semibold text-gray-300 transition hover:border-white/25 hover:text-gray-100"
              >
                Cancel
              </button>
            </div>
          </form>
        </div>
      )}
    </section>
  );
}
