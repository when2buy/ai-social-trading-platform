import { Sparkline } from "./Sparkline";

const currencyFormatter = new Intl.NumberFormat("en-US", {
  style: "currency",
  currency: "USD",
  minimumFractionDigits: 2,
});

type AgentCardProps = {
  agentName: string;
  creatorName: string;
  status: "Running ✅" | "Paused ⏸️" | string;
  totalPnL: number;
  dailyPnL: number;
  sparklineData: number[];
};

function formatCurrency(value: number) {
  const formatted = currencyFormatter.format(Math.abs(value));
  const sign = value < 0 ? "-" : "";
  return `${sign}${formatted}`;
}

export function AgentCard({
  agentName,
  creatorName,
  status,
  totalPnL,
  dailyPnL,
  sparklineData,
}: AgentCardProps) {
  const pnlPositive = totalPnL >= 0;
  const dailyPositive = dailyPnL >= 0;
  const badgeColor = status.includes("Running")
    ? "bg-[rgba(0,209,193,0.2)] text-[#00D1C1]"
    : "bg-[rgba(148,163,184,0.2)] text-gray-300";

  return (
    <div className="glass-surface group relative flex flex-col gap-4 overflow-hidden rounded-3xl p-6 transition-all duration-300 hover:-translate-y-1 hover:border-[#4A89F7]/40 hover:shadow-[0_35px_80px_rgba(10,20,54,0.55)]">
      <div className="absolute inset-0 opacity-0 transition-opacity duration-300 group-hover:opacity-100">
        <div className="absolute inset-0 bg-gradient-to-br from-[#4A89F7]/10 via-transparent to-transparent" />
      </div>
      <div className="flex items-start justify-between">
        <div className="space-y-1">
          <p className="text-[11px] uppercase tracking-[0.35em] text-gray-400">
            {creatorName}
          </p>
          <h3 className="text-xl font-semibold text-gray-100">{agentName}</h3>
        </div>
        <span
          className={`rounded-full px-3 py-1 text-[11px] font-semibold uppercase tracking-[0.25em] ${badgeColor}`}
        >
          {status}
        </span>
      </div>

      <Sparkline
        data={sparklineData}
        className="w-full translate-y-1"
        color={pnlPositive ? "#00D1C1" : "#FF4D4D"}
      />

      <div className="flex items-center justify-between pt-2 text-sm">
        <div>
          <p className="text-xs uppercase tracking-widest text-gray-500">
            Total PnL
          </p>
          <p
            className={`text-lg font-semibold ${
              pnlPositive ? "text-[#00D1C1]" : "text-[#FF4D4D]"
            }`}
          >
            {formatCurrency(totalPnL)}
          </p>
        </div>
        <div className="text-right">
          <p className="text-xs uppercase tracking-widest text-gray-500">
            24h Change
          </p>
          <p
            className={`text-lg font-semibold ${
              dailyPositive ? "text-[#00D1C1]" : "text-[#FF4D4D]"
            }`}
          >
            {formatCurrency(dailyPnL)}
          </p>
        </div>
      </div>
    </div>
  );
}
