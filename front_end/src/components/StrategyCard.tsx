type StrategyCardProps = {
  strategyName: string;
  creatorName: string;
  monthlyPrice: number;
  sharpeRatio: number;
  liveDays: number;
  subscriberCount: number;
};

const currencyFormatter = new Intl.NumberFormat("en-US", {
  style: "currency",
  currency: "USD",
  minimumFractionDigits: 0,
});

export function StrategyCard({
  strategyName,
  creatorName,
  monthlyPrice,
  sharpeRatio,
  liveDays,
  subscriberCount,
}: StrategyCardProps) {
  return (
    <div className="glass-surface group relative flex flex-col gap-5 overflow-hidden rounded-3xl p-6 transition-all duration-300 hover:-translate-y-1 hover:border-[#4A89F7]/40 hover:shadow-[0_35px_90px_rgba(4,12,32,0.45)]">
      <div className="absolute inset-0 bg-gradient-to-br from-[#4A89F7]/12 via-transparent to-transparent opacity-0 transition group-hover:opacity-100" />
      <div className="relative">
        <p className="text-[11px] uppercase tracking-[0.35em] text-gray-400">
          {creatorName}
        </p>
        <h3 className="mt-2 text-xl font-semibold text-gray-100">
          {strategyName}
        </h3>
      </div>

      <div className="relative grid grid-cols-2 gap-4 text-sm text-gray-300">
        <span className="flex flex-col">
          <span className="text-[11px] uppercase tracking-[0.35em] text-gray-500">
            Subscription
          </span>
          <span className="text-lg font-semibold text-[#00D1C1]">
            {currencyFormatter.format(monthlyPrice)}/mo
          </span>
        </span>
        <span className="flex flex-col">
          <span className="text-[11px] uppercase tracking-[0.35em] text-gray-500">
            Sharpe
          </span>
          <span className="text-lg font-semibold text-gray-200">
            {sharpeRatio.toFixed(2)}
          </span>
        </span>
        <span className="flex flex-col">
          <span className="text-[11px] uppercase tracking-[0.35em] text-gray-500">
            Live Days
          </span>
          <span className="text-lg font-semibold text-gray-200">
            {liveDays}+ days
          </span>
        </span>
        <span className="flex flex-col">
          <span className="text-[11px] uppercase tracking-[0.35em] text-gray-500">
            Subscribers
          </span>
          <span className="text-lg font-semibold text-gray-200">
            {subscriberCount.toLocaleString()}
          </span>
        </span>
      </div>

      <button
        type="button"
        className="relative mt-auto rounded-2xl border border-[#4A89F7]/50 bg-[#4A89F7]/20 px-4 py-2 text-center text-sm font-semibold text-[#d5e1ff] transition hover:border-[#4A89F7]/70 hover:text-white"
      >
        Subscribe
      </button>
    </div>
  );
}
