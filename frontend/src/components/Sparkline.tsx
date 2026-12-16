interface SparklineProps {
  values: number[];
  secondaryValues?: number[];
  stroke?: string;
  secondaryStroke?: string;
  height?: number;
  label: string;
}

export function Sparkline({
  values,
  secondaryValues,
  stroke = "var(--accent-cyan)",
  secondaryStroke = "var(--accent-emerald)",
  height = 36,
  label,
}: SparklineProps) {
  const width = 180;
  const padY = 3;

  const allValues = secondaryValues ? [...values, ...secondaryValues] : values;
  if (allValues.length === 0) {
    return (
      <svg
        className="sparkline"
        viewBox={`0 0 ${width} ${height}`}
        preserveAspectRatio="none"
        role="img"
        aria-label={label}
      >
        <line
          x1={0}
          y1={height - padY}
          x2={width}
          y2={height - padY}
          stroke="var(--border-subtle)"
          strokeWidth={1}
          strokeDasharray="3 3"
        />
      </svg>
    );
  }

  const maxVal = Math.max(...allValues, 1);
  const minVal = 0;
  const span = maxVal - minVal || 1;

  const buildPoints = (series: number[]): string => {
    if (series.length === 1) {
      const y = height - padY - ((series[0] - minVal) / span) * (height - padY * 2);
      return `0,${y.toFixed(1)} ${width},${y.toFixed(1)}`;
    }
    const stepX = width / (series.length - 1);
    return series
      .map((val, idx) => {
        const x = idx * stepX;
        const y = height - padY - ((val - minVal) / span) * (height - padY * 2);
        return `${x.toFixed(1)},${y.toFixed(1)}`;
      })
      .join(" ");
  };

  const primaryPoints = buildPoints(values);
  const areaPoints = `0,${height} ${primaryPoints} ${width},${height}`;

  return (
    <svg
      className="sparkline"
      viewBox={`0 0 ${width} ${height}`}
      preserveAspectRatio="none"
      role="img"
      aria-label={label}
    >
      <polygon points={areaPoints} fill={stroke} fillOpacity={0.12} />
      <polyline
        points={primaryPoints}
        fill="none"
        stroke={stroke}
        strokeWidth={1.75}
        strokeLinecap="round"
        strokeLinejoin="round"
      />
      {secondaryValues && secondaryValues.length > 0 && (
        <polyline
          points={buildPoints(secondaryValues)}
          fill="none"
          stroke={secondaryStroke}
          strokeWidth={1.5}
          strokeDasharray="4 2"
          strokeLinecap="round"
          strokeLinejoin="round"
        />
      )}
    </svg>
  );
}
