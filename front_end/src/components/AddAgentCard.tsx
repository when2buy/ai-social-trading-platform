import { useState } from "react";

type AddAgentCardProps = {
  onCreateOption: (action: "lab" | "market") => void;
};

export function AddAgentCard({ onCreateOption }: AddAgentCardProps) {
  const [isOpen, setIsOpen] = useState(false);

  return (
    <div className="relative flex flex-col items-center justify-center gap-4 rounded-3xl border border-dashed border-[#4A89F7]/40 bg-[rgba(22,32,54,0.45)] p-6 text-center text-gray-400 shadow-[0_20px_45px_rgba(4,12,32,0.35)] transition hover:border-[#4A89F7]/60 hover:text-gray-100">
      <button
        type="button"
        onClick={() => setIsOpen((prev) => !prev)}
        className="flex h-14 w-14 items-center justify-center rounded-full border border-[#4A89F7]/40 bg-[rgba(13,22,42,0.9)] text-3xl leading-none text-[#4A89F7] shadow-inner shadow-[#4A89F7]/20 transition hover:border-[#4A89F7]/70 hover:shadow-[#4A89F7]/40"
        aria-label="Add new agent"
      >
        +
      </button>
      <p className="text-sm font-semibold uppercase tracking-[0.35em] text-gray-400">
        Create or Subscribe
      </p>
      <p className="text-xs text-gray-500">
        Launch new ideas or subscribe to live strategies.
      </p>

      {isOpen && (
        <div className="absolute inset-0 z-10 flex items-center justify-center rounded-3xl border border-white/10 bg-[rgba(4,9,25,0.95)] p-6 backdrop-blur-xl">
          <div className="flex flex-col gap-3 text-sm text-gray-100">
            <p className="text-gray-400">Choose your next step:</p>
            <button
              type="button"
              onClick={() => {
                onCreateOption("lab");
                setIsOpen(false);
              }}
              className="rounded-lg border border-[#4A89F7]/40 bg-[#4A89F7]/10 px-4 py-3 text-left font-semibold text-[#c9d8ff] transition hover:bg-[#4A89F7]/20"
            >
              Create a new strategy in the Lab (🧪)
            </button>
            <button
              type="button"
              onClick={() => {
                onCreateOption("market");
                setIsOpen(false);
              }}
              className="rounded-lg border border-[#00D1C1]/30 bg-[#00D1C1]/10 px-4 py-3 text-left font-semibold text-[#00f1de] transition hover:bg-[#00D1C1]/20"
            >
              Subscribe to a strategy from the Market (🛒)
            </button>
            <button
              type="button"
              onClick={() => setIsOpen(false)}
              className="mt-2 text-xs text-gray-500 hover:text-gray-300"
            >
              Dismiss
            </button>
          </div>
        </div>
      )}
    </div>
  );
}
