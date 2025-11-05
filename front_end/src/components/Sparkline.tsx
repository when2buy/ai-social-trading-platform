type SparklineProps = {
  data: number[];
  color?: string;
  className?: string;
};

const DEFAULT_COLOR = "#00D1C1";

export function Sparkline({
  data,
  color = DEFAULT_COLOR,
  className,
}: SparklineProps) {
  if (!data.length) {
    return (
      <div
        className={`h-12 w-full rounded bg-gray-800/60 ${className ?? ""}`}
        aria-hidden
      />
    );
  }

  const width = 140;
  const height = 48;
  const max = Math.max(...data);
  const min = Math.min(...data);
  const span = max - min || 1;

  const points = data
    .map((point, index) => {
      const x = (index / (data.length - 1 || 1)) * (width - 8) + 4;
      const y = height - ((point - min) / span) * (height - 8) - 4;
      return `${x},${y}`;
    })
    .join(" ");

  const showZero = min < 0 && max > 0;
  const zeroY = height - ((0 - min) / span) * (height - 8) - 4;

  return (
    <svg
      className={className}
      width={width}
      height={height}
      viewBox={`0 0 ${width} ${height}`}
      role="img"
      aria-label="Performance sparkline"
    >
      <defs>
        <linearGradient id="sparklineGradient" x1="0" x2="0" y1="0" y2="1">
          <stop offset="0%" stopColor={color} stopOpacity={0.6} />
          <stop offset="100%" stopColor={color} stopOpacity={0.05} />
        </linearGradient>
      </defs>
      <polyline
        points={`4,${height - 4} ${points} ${width - 4},${height - 4}`}
        fill="url(#sparklineGradient)"
        stroke="none"
      />
      <polyline
        points={points}
        fill="none"
        stroke={color}
        strokeWidth="2"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
      {showZero && zeroY >= 0 && zeroY <= height && (
        <line
          x1="0"
          x2={width}
          y1={zeroY}
          y2={zeroY}
          stroke="rgba(255,255,255,0.1)"
          strokeDasharray="4"
        />
      )}
    </svg>
  );
}
