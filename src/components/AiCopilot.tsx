"use client";

import { useMemo, useState } from "react";

type DataAlert = {
  id: string;
  title: string;
  body: string;
  contextLink?: string;
};

const PROHIBITED_TERMS = [
  "should",
  "must",
  "recommend",
  "advice",
  "advise",
  "buy",
  "sell",
  "exit",
  "enter",
  "allocate",
];

function assertCompliantCopy(text: string) {
  const normalized = text.toLowerCase();
  const violation = PROHIBITED_TERMS.find((term) =>
    normalized.includes(term),
  );

  if (violation) {
    throw new Error(
      `AI Copilot copy includes prohibited language "${violation}". Data alerts must remain descriptive only.`,
    );
  }
}

export function AiCopilot() {
  const alerts = useMemo<DataAlert[]>(() => {
    const generated: DataAlert[] = [
      {
        id: "correlation-qqq",
        title: "Data Alert",
        body:
          "AI Data Analyst reports: Portfolio correlation to QQQ over 30 days is 0.93 (elevated). Agent-B accounts for 68% of the correlation change.",
      },
      {
        id: "drawdown-monitor",
        title: "Data Alert",
        body:
          "AI Data Analyst reports: Agent-Atlas drawdown depth reached 9.4% during the last volatility window. Recovery time is averaging 2.3 sessions.",
      },
    ];

    generated.forEach((alert) => {
      assertCompliantCopy(alert.title);
      assertCompliantCopy(alert.body);
    });

    return generated;
  }, []);

  const [isOpen, setIsOpen] = useState(false);
  const [unreadCount, setUnreadCount] = useState(alerts.length);

  function togglePanel() {
    setIsOpen((prev) => {
      const next = !prev;
      if (!prev && unreadCount > 0) {
        setUnreadCount(0);
      }
      return next;
    });
  }

  const showPulse = unreadCount > 0;

  return (
    <>
      <button
        type="button"
        className={`fixed bottom-8 right-8 flex h-16 w-16 items-center justify-center rounded-2xl border border-[#4A89F7]/60 bg-[radial-gradient(circle_at_30%_30%,rgba(128,168,255,0.45),rgba(46,96,210,0.85))] text-2xl text-white shadow-[0_25px_65px_rgba(36,78,180,0.55)] transition hover:shadow-[0_30px_80px_rgba(36,78,180,0.65)] ${
          showPulse ? "animate-[pulse_1.8s_infinite]" : ""
        }`}
        onClick={togglePanel}
        aria-label="Open AI Copilot data alerts"
      >
        🔵
      </button>

      {isOpen && (
        <div className="fixed inset-y-0 right-0 z-40 w-full max-w-md border-l border-white/10 bg-[rgba(3,8,20,0.9)] backdrop-blur-xl">
          <div className="flex h-full flex-col">
            <header className="flex items-center justify-between border-b border-white/10 px-6 py-5">
              <div>
                <p className="text-[11px] uppercase tracking-[0.4em] text-[#8fa8ff]">
                  AI Data Copilot
                </p>
                <h2 className="text-xl font-semibold text-gray-100">
                  Regulatory-Safe Data Reporting
                </h2>
              </div>
              <button
                type="button"
                onClick={() => setIsOpen(false)}
                className="rounded-full border border-white/10 bg-[rgba(7,12,24,0.8)] px-3 py-1 text-xs text-gray-300 transition hover:border-[#4A89F7]/40 hover:text-white"
              >
                Close
              </button>
            </header>

            <div className="flex-1 overflow-y-auto px-6 py-6">
              <div className="flex flex-col gap-5">
                {alerts.map((alert) => (
                  <article
                    key={alert.id}
                    className="rounded-3xl border border-white/10 bg-[rgba(8,14,28,0.75)] p-5 text-sm text-gray-300 shadow-inner shadow-black/30"
                  >
                    <h3 className="text-base font-semibold text-[#9db6ff]">
                      {alert.title}
                    </h3>
                    <p className="mt-2 leading-relaxed text-gray-200">
                      {alert.body}
                    </p>
                    <div className="mt-4 flex gap-3">
                      <button
                        type="button"
                        className="rounded-2xl border border-[#4A89F7]/40 bg-[#4A89F7]/10 px-4 py-2 text-xs font-semibold text-[#c7d6ff] transition hover:border-[#4A89F7]/60 hover:text-white"
                      >
                        See Full Report
                      </button>
                      <button
                        type="button"
                        className="rounded-2xl border border-white/10 px-4 py-2 text-xs font-semibold text-gray-300 transition hover:border-white/20 hover:text-gray-100"
                      >
                        Dismiss
                      </button>
                    </div>
                  </article>
                ))}
              </div>
            </div>
          </div>
        </div>
      )}
    </>
  );
}
