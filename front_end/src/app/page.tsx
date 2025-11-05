"use client";

import { useMemo, useState } from "react";
import { AiCopilot } from "../components/AiCopilot";
import { Dashboard } from "../components/Dashboard";
import { SettingsPanel } from "../components/SettingsPanel";
import { StrategyLab } from "../components/StrategyLab";
import { StrategyMarket } from "../components/StrategyMarket";

type ViewKey = "dashboard" | "lab" | "market" | "settings";

const navItems: Array<{
  key: ViewKey;
  icon: string;
  label: string;
}> = [
  { key: "dashboard", icon: "🏠", label: "Dashboard" },
  { key: "lab", icon: "🧪", label: "Strategy Lab" },
  { key: "market", icon: "🛒", label: "Strategy Market" },
  { key: "settings", icon: "⚙️", label: "Settings" },
];

export default function Home() {
  const [activeView, setActiveView] = useState<ViewKey>("dashboard");

  const navLabel = useMemo(
    () => navItems.find((item) => item.key === activeView)?.label ?? "",
    [activeView],
  );

  return (
    <div className="flex min-h-screen text-gray-200">
      <nav className="fixed inset-y-0 left-0 z-20 flex w-24 flex-col items-center gap-8 border-r border-white/5 bg-[#050b18]/70 pb-10 pt-9 shadow-2xl shadow-black/40 backdrop-blur-xl">
        <div className="flex h-14 w-14 items-center justify-center rounded-2xl border border-white/10 bg-gradient-to-br from-[#1c2d52] via-[#0f1a35] to-[#081022] text-3xl shadow-lg shadow-black/50">
          ⚡️
        </div>
        <div className="flex flex-1 flex-col items-center gap-4">
          {navItems.map((item) => {
            const isActive = item.key === activeView;
            return (
              <button
                key={item.key}
                type="button"
                onClick={() => setActiveView(item.key)}
                className={`group relative flex h-12 w-12 items-center justify-center rounded-2xl text-2xl transition ${
                  isActive
                    ? "bg-gradient-to-br from-[#233463] to-[#080f1f] text-[#4A89F7] shadow-[0_12px_25px_rgba(16,36,86,0.45)]"
                    : "border border-white/5 bg-white/5 text-gray-500 hover:text-gray-200"
                }`}
                aria-label={item.label}
              >
                {item.icon}
                <span className="pointer-events-none absolute left-14 top-1/2 hidden -translate-y-1/2 rounded-lg border border-white/10 bg-[#0a142b]/90 px-3 py-1 text-xs tracking-wide text-gray-200 shadow-lg shadow-black/25 backdrop-blur group-hover:flex">
                  {item.label}
                </span>
              </button>
            );
          })}
        </div>
        <p className="text-center text-[10px] uppercase tracking-[0.3em] text-gray-600">
          When2Buy
        </p>
      </nav>

      <main className="ml-24 flex-1 overflow-y-auto">
        <div className="relative mx-auto flex min-h-screen max-w-6xl flex-col gap-12 px-6 pb-24 pt-14 sm:px-12">
          <div className="absolute inset-0 -z-10 mx-auto max-w-6xl">
            <div className="h-full rounded-3xl border border-white/5 bg-[rgba(255,255,255,0.02)] shadow-[0_45px_120px_rgba(4,10,25,0.75)] backdrop-blur-3xl" />
          </div>
          <header className="flex flex-col gap-3 rounded-3xl border border-white/5 bg-[rgba(255,255,255,0.03)] px-8 py-10 shadow-[0_30px_80px_rgba(6,12,32,0.65)] backdrop-blur-2xl">
            <p className="section-heading">{navLabel || "Overview"}</p>
            <h1 className="text-4xl font-semibold leading-tight text-gray-100">
              The OS for Strategy Creators
            </h1>
            <p className="max-w-2xl text-sm leading-relaxed text-gray-400">
              When2Buy is a technology platform delivering data reports,
              automation tooling, and a compliant marketplace. Decisions stay
              with the user—always. Every module in this workspace is engineered
              as Calm Tech: confident, legible, and regulation-forward.
            </p>
            <div className="mt-4 flex flex-wrap items-center gap-4 text-xs text-gray-400">
              <span className="rounded-full border border-white/10 bg-[rgba(8,16,32,0.6)] px-3 py-1 uppercase tracking-[0.3em] text-[#4A89F7]">
                SaaS Platform
              </span>
              <span className="rounded-full border border-white/10 bg-[rgba(8,16,32,0.6)] px-3 py-1 uppercase tracking-[0.3em] text-[#00D1C1]">
                Data Reporting
              </span>
              <span className="rounded-full border border-white/10 bg-[rgba(8,16,32,0.6)] px-3 py-1 uppercase tracking-[0.3em] text-[#FF4D4D]">
                Compliance Shield
              </span>
            </div>
          </header>

          <section className="pb-8">
            {activeView === "dashboard" && (
              <Dashboard onNavigate={(view) => setActiveView(view)} />
            )}
            {activeView === "lab" && <StrategyLab />}
            {activeView === "market" && <StrategyMarket />}
            {activeView === "settings" && <SettingsPanel />}
          </section>
        </div>
      </main>

      <AiCopilot />
    </div>
  );
}
