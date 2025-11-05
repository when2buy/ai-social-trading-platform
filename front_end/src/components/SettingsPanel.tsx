export function SettingsPanel() {
  return (
    <section className="flex flex-col gap-8">
      <header className="relative overflow-hidden rounded-3xl border border-white/10 bg-gradient-to-br from-[#1d2e55]/70 via-[#101a36]/85 to-[#050a1b] p-8 shadow-[0_30px_80px_rgba(4,12,32,0.55)]">
        <div className="absolute inset-0 bg-[radial-gradient(circle_at_15%_-20%,rgba(0,209,193,0.2),transparent_60%)]" />
        <div className="relative space-y-4">
          <p className="section-heading text-[#8fb4ff]">Settings</p>
          <h2 className="text-3xl font-semibold text-gray-100">
            Account, API Keys &amp; Billing
          </h2>
          <p className="max-w-2xl text-sm text-gray-300">
            Manage authentication, marketplace billing preferences, and personal
            compliance notes. When2Buy operates strictly as a technology
            provider—no advisory privileges implied.
          </p>
        </div>
      </header>

      <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
        <div className="glass-surface relative overflow-hidden rounded-3xl p-6">
          <div className="absolute inset-0 bg-gradient-to-br from-[#4A89F7]/15 via-transparent to-transparent opacity-70" />
          <div className="relative space-y-4">
            <h3 className="text-lg font-semibold text-gray-100">API Keys</h3>
            <p className="text-sm text-gray-300">
              Generate or revoke API credentials for connecting external
              execution brokers. Keys only authorize actions you explicitly
              enable.
            </p>
            <button
              type="button"
              className="rounded-2xl border border-[#4A89F7]/50 bg-[#4A89F7]/15 px-4 py-2 text-sm font-semibold text-[#d5e1ff] transition hover:border-[#4A89F7]/70 hover:text-white"
            >
              Manage Keys
            </button>
          </div>
        </div>

        <div className="glass-surface relative overflow-hidden rounded-3xl p-6">
          <div className="absolute inset-0 bg-gradient-to-br from-[#00D1C1]/15 via-transparent to-transparent opacity-70" />
          <div className="relative space-y-4">
            <h3 className="text-lg font-semibold text-gray-100">Billing</h3>
            <p className="text-sm text-gray-300">
              Update your subscription plan or review marketplace earnings. Fees
              remain subscription-based; When2Buy never shares performance
              upside.
            </p>
            <button
              type="button"
              className="rounded-2xl border border-[#00D1C1]/60 bg-[#00D1C1]/15 px-4 py-2 text-sm font-semibold text-[#00f6e5] transition hover:border-[#00D1C1]/80 hover:text-white"
            >
              Open Billing Portal
            </button>
          </div>
        </div>
      </div>
    </section>
  );
}
