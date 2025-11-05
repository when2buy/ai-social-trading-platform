import { AddAgentCard } from "./AddAgentCard";
import { AgentCard } from "./AgentCard";

type DashboardProps = {
  onNavigate: (view: "lab" | "market") => void;
};

const agents = [
  {
    agentName: "Agent-Atlas",
    creatorName: "Self-Created",
    status: "Running ✅",
    totalPnL: 18324.54,
    dailyPnL: 542.18,
    sparklineData: [12, 14, 11, 16, 19, 18, 22, 25, 23, 27],
  },
  {
    agentName: "Agent-B",
    creatorName: "by QuantGod_88",
    status: "Running ✅",
    totalPnL: 9324.91,
    dailyPnL: -124.44,
    sparklineData: [8, 9, 12, 10, 14, 17, 13, 12, 15, 14],
  },
  {
    agentName: "NightShift FX",
    creatorName: "Self-Created",
    status: "Paused ⏸️",
    totalPnL: -2143.73,
    dailyPnL: 42.05,
    sparklineData: [6, 5, 4, 6, 5, 7, 3, 4, 5, 6],
  },
];

export function Dashboard({ onNavigate }: DashboardProps) {
  const baseCapital = 60000;
  const aggregatePnL = agents.reduce((acc, agent) => acc + agent.totalPnL, 0);
  const totalAssets = baseCapital + aggregatePnL;
  const todaysPnL = agents.reduce((acc, agent) => acc + agent.dailyPnL, 0);
  const todaysPercent = (todaysPnL / Math.max(totalAssets || 1, 1)) * 100;

  const todaysColor = todaysPnL >= 0 ? "text-[#00D1C1]" : "text-[#FF4D4D]";

  return (
    <section className="flex flex-col gap-10">
      <header className="relative overflow-hidden rounded-3xl border border-white/10 bg-gradient-to-br from-[#22396f]/65 via-[#101b38]/90 to-[#070c1a]/95 p-10 shadow-[0_35px_90px_rgba(4,12,32,0.55)]">
        <div className="absolute inset-0 bg-[radial-gradient(circle_at_20%_-10%,rgba(74,137,247,0.35),transparent_55%)]" />
        <div className="relative grid grid-cols-1 gap-8 md:grid-cols-[2fr_1fr]">
          <div className="space-y-4">
            <p className="section-heading text-[#8ea6ff]">CEO Summary</p>
            <h2 className="text-4xl font-semibold text-gray-100">
              ${totalAssets.toLocaleString(undefined, { minimumFractionDigits: 2 })}
            </h2>
            <p className="max-w-md text-sm text-gray-300">
              Aggregate assets managed across your running strategy agents,
              excluding capital you have not yet allocated. Metrics update in
              real time as data reports stream in from connected brokers.
            </p>
            <div className="flex flex-wrap gap-3 text-xs text-gray-300">
              <span className="rounded-full border border-[#00D1C1]/25 bg-[#00D1C1]/10 px-3 py-1 uppercase tracking-[0.3em] text-[#00f6e5]">
                Live Signals
              </span>
              <span className="rounded-full border border-white/10 bg-white/10 px-3 py-1 uppercase tracking-[0.3em] text-[#b6c6ff]">
                Auto Reports
              </span>
            </div>
          </div>
          <div className="flex flex-col justify-between gap-4 rounded-2xl border border-white/10 bg-[rgba(7,11,25,0.55)] p-6 backdrop-blur-xl">
            <div>
              <p className="text-[11px] uppercase tracking-[0.4em] text-gray-500">
                Today&apos;s P&amp;L
              </p>
              <p className={`mt-2 text-4xl font-semibold ${todaysColor}`}>
                {todaysPnL >= 0 ? "+" : "-"}$
                {Math.abs(todaysPnL).toLocaleString(undefined, {
                  minimumFractionDigits: 2,
                })}
              </p>
              <p className="mt-2 text-sm text-gray-400">
                ({todaysPercent >= 0 ? "+" : "-"}
                {Math.abs(todaysPercent).toFixed(2)}%) versus allocated capital
                baseline.
              </p>
            </div>
            <button
              type="button"
              onClick={() => onNavigate("lab")}
              className="rounded-2xl border border-[#4A89F7]/40 bg-[rgba(74,137,247,0.12)] px-4 py-3 text-sm font-semibold text-[#bcd1ff] transition hover:border-[#4A89F7]/70 hover:text-white"
            >
              Iterate strategy in the Lab →
            </button>
          </div>
        </div>
      </header>

      <div>
        <div className="mb-6 flex flex-col gap-2 sm:flex-row sm:items-center sm:justify-between">
          <div>
            <p className="section-heading">Agent Deck</p>
            <h2 className="text-2xl font-semibold text-gray-100">
              Operational view across live agents
            </h2>
            <p className="text-sm text-gray-500">
              Monitor live performance across your running and paused agents.
            </p>
          </div>
          <div className="flex gap-3">
            <button
              type="button"
              onClick={() => onNavigate("market")}
              className="rounded-full border border-white/10 bg-[rgba(13,20,40,0.7)] px-5 py-2 text-xs font-semibold text-gray-300 transition hover:border-[#4A89F7]/40 hover:text-white"
            >
              Browse Marketplace
            </button>
            <button
              type="button"
              onClick={() => onNavigate("lab")}
              className="rounded-full border border-[#00D1C1]/40 bg-[#00D1C1]/10 px-5 py-2 text-xs font-semibold text-[#00f6e5] transition hover:border-[#00D1C1]/70"
            >
              Spin up new agent
            </button>
          </div>
        </div>
        <div className="grid grid-cols-1 gap-6 md:grid-cols-2 xl:grid-cols-3">
          {agents.map((agent) => (
            <AgentCard key={agent.agentName} {...agent} />
          ))}
          <AddAgentCard onCreateOption={onNavigate} />
        </div>
      </div>
    </section>
  );
}
