"use client";

import { useMemo, useState } from "react";
import { StrategyCard } from "./StrategyCard";

const strategies = [
  {
    strategyName: "Gamma Glide",
    creatorName: "by VegaVerse",
    monthlyPrice: 30,
    sharpeRatio: 1.62,
    liveDays: 210,
    subscriberCount: 842,
  },
  {
    strategyName: "Signal Foundry",
    creatorName: "by QuantGod_88",
    monthlyPrice: 45,
    sharpeRatio: 1.94,
    liveDays: 310,
    subscriberCount: 1210,
  },
  {
    strategyName: "Pacific Swing",
    creatorName: "by NightShift Labs",
    monthlyPrice: 27,
    sharpeRatio: 1.31,
    liveDays: 162,
    subscriberCount: 502,
  },
  {
    strategyName: "Arbitect",
    creatorName: "by AtlasQuant",
    monthlyPrice: 60,
    sharpeRatio: 2.11,
    liveDays: 420,
    subscriberCount: 1398,
  },
];

export function StrategyMarket() {
  const [query, setQuery] = useState("");
  const [priceCap, setPriceCap] = useState<number | null>(null);

  const filteredStrategies = useMemo(() => {
    return strategies.filter((strategy) => {
      const matchesQuery =
        !query ||
        strategy.strategyName.toLowerCase().includes(query.toLowerCase()) ||
        strategy.creatorName.toLowerCase().includes(query.toLowerCase());
      const matchesPrice = priceCap ? strategy.monthlyPrice <= priceCap : true;
      return matchesQuery && matchesPrice;
    });
  }, [query, priceCap]);

  return (
    <section className="flex flex-col gap-8">
      <header className="relative overflow-hidden rounded-3xl border border-white/10 bg-gradient-to-br from-[#1d2e55]/70 via-[#101a36]/85 to-[#050a1b] p-8 shadow-[0_30px_80px_rgba(4,12,32,0.55)]">
        <div className="absolute inset-0 bg-[radial-gradient(circle_at_80%_-20%,rgba(74,137,247,0.28),transparent_55%)]" />
        <div className="relative space-y-4">
          <p className="section-heading text-[#95b8ff]">Strategy Market</p>
          <h2 className="text-3xl font-semibold text-gray-100">
            Discover flat-fee subscription strategies
          </h2>
          <p className="max-w-2xl text-sm text-gray-300">
            Listings focus on instrumentation and telemetry. Subscribers retain
            full discretion. Commission model remains fixed per marketplace
            policy—no performance fees.
          </p>
          <div className="flex flex-wrap gap-3 text-xs text-gray-300">
            <span className="rounded-full border border-[#00D1C1]/30 bg-[#00D1C1]/10 px-3 py-1 uppercase tracking-[0.3em] text-[#00f6e5]">
              Objective Data
            </span>
            <span className="rounded-full border border-white/10 bg-white/5 px-3 py-1 uppercase tracking-[0.3em] text-[#b8c7ff]">
              Fixed Subscription
            </span>
          </div>
        </div>
      </header>

      <div className="glass-surface flex flex-wrap items-center gap-4 rounded-3xl border border-white/10 px-6 py-5">
        <div className="min-w-[240px] flex-1">
          <label className="text-[11px] uppercase tracking-[0.35em] text-gray-500">
            Search
            <input
              value={query}
              onChange={(event) => setQuery(event.target.value)}
              placeholder="Search by strategy or creator..."
              className="mt-2 w-full rounded-2xl border border-white/10 bg-[rgba(7,13,28,0.85)] p-3 text-sm text-gray-100 placeholder:text-gray-500 focus:border-[#4A89F7]/60 focus:outline-none"
            />
          </label>
        </div>
        <div>
          <label className="text-[11px] uppercase tracking-[0.35em] text-gray-500">
            Price Cap
            <select
              value={priceCap ?? ""}
              onChange={(event) =>
                setPriceCap(event.target.value ? Number(event.target.value) : null)
              }
              className="mt-2 rounded-2xl border border-white/10 bg-[rgba(7,13,28,0.85)] px-4 py-3 text-sm text-gray-100 focus:border-[#4A89F7]/60 focus:outline-none"
            >
              <option value="">Any price</option>
              <option value="25">Up to $25/mo</option>
              <option value="35">Up to $35/mo</option>
              <option value="50">Up to $50/mo</option>
            </select>
          </label>
        </div>
      </div>

      <div className="grid grid-cols-1 gap-6 md:grid-cols-2 xl:grid-cols-3">
        {filteredStrategies.map((strategy) => (
          <StrategyCard key={strategy.strategyName} {...strategy} />
        ))}
        {filteredStrategies.length === 0 && (
          <div className="col-span-full rounded-3xl border border-white/10 bg-[rgba(8,14,28,0.75)] p-10 text-center text-sm text-gray-400 shadow-inner shadow-black/20">
            No strategies match the current filters. Adjust search criteria to
            explore more listings.
          </div>
        )}
      </div>
    </section>
  );
}
