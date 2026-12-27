import {
  Area, AreaChart, Bar, BarChart, CartesianGrid, Cell, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis,
} from "recharts";
import type { ReactNode } from "react";
import { AXIS, Empty, GRID, SERIES } from "./ui";

export interface Series {
  key: string;
  label: string;
  color?: string; // defaults to the categorical slot for its position
  format?: (v: number) => string;
}

type Row = Record<string, unknown>;

function ChartTooltip({ active, payload, label, series, labelFormat }: {
  active?: boolean; payload?: { dataKey: string; value: number; color: string }[]; label?: unknown;
  series: Series[]; labelFormat?: (v: unknown) => string;
}) {
  if (!active || !payload?.length) return null;
  return (
    <div className="rounded-lg border border-ink-line bg-ink-2 px-3 py-2 text-xs shadow-lg">
      <div className="mb-1 font-medium text-text">{labelFormat ? labelFormat(label) : String(label)}</div>
      {payload.map((p) => {
        const s = series.find((x) => x.key === p.dataKey);
        return (
          <div key={p.dataKey} className="flex items-center gap-2 text-text-muted">
            <span className="inline-block h-2 w-2 rounded-full" style={{ background: p.color }} aria-hidden />
            <span>{s?.label ?? p.dataKey}</span>
            <span className="num ml-auto pl-3 text-text">{s?.format ? s.format(p.value) : p.value}</span>
          </div>
        );
      })}
    </div>
  );
}

/** Legend text stays in the neutral text colour; the swatch alone carries the series colour. */
const legendLabel = (series: Series[]) => (value: string) => (
  <span style={{ color: AXIS }}>{series.find((s) => s.key === value)?.label ?? value}</span>
);

const axisProps = { stroke: AXIS, fontSize: 11, tickLine: false, axisLine: { stroke: GRID } } as const;

function Frame({ height, children, label }: { height: number; children: ReactNode; label: string }) {
  return (
    <div style={{ height }} role="img" aria-label={label}>
      <ResponsiveContainer width="100%" height="100%">{children as React.ReactElement}</ResponsiveContainer>
    </div>
  );
}

/** Drill-down: the row under the pointer when the chart is clicked (Recharts 2 passes its index). */
const pointClick = (data: Row[], onPointClick?: (row: Row) => void) =>
  onPointClick
    ? (state: { activeTooltipIndex?: number } | null) => {
        const i = state?.activeTooltipIndex;
        if (i !== undefined && i >= 0 && data[i]) onPointClick(data[i]);
      }
    : undefined;

export function LineSeriesChart({ data, x, series, height = 260, xFormat, yFormat, area = false, label, onPointClick }: {
  data: Row[]; x: string; series: Series[]; height?: number; xFormat?: (v: unknown) => string;
  yFormat?: (v: number) => string; area?: boolean; label: string; onPointClick?: (row: Row) => void;
}) {
  if (!data.length) return <Empty title="Nothing to show" hint="No values in the chosen period." />;
  const click = pointClick(data, onPointClick);
  const style = onPointClick ? { cursor: "pointer" } : undefined;
  const color = (s: Series, i: number) => s.color ?? SERIES[i % SERIES.length];
  const common = (
    <>
      <CartesianGrid stroke={GRID} strokeDasharray="0" vertical={false} />
      <XAxis dataKey={x} {...axisProps} tickFormatter={xFormat as (v: unknown) => string} minTickGap={24} />
      <YAxis {...axisProps} tickFormatter={yFormat} width={64} />
      <Tooltip content={<ChartTooltip series={series} labelFormat={xFormat} />} cursor={{ stroke: AXIS, strokeWidth: 1 }} />
      {series.length > 1 && <Legend wrapperStyle={{ fontSize: 12 }} formatter={legendLabel(series)} />}
    </>
  );
  return (
    <Frame height={height} label={label}>
      {area ? (
        <AreaChart data={data} margin={{ top: 8, right: 12, left: 0, bottom: 0 }} onClick={click} style={style}>
          {common}
          {series.map((s, i) => (
            <Area key={s.key} type="monotone" dataKey={s.key} stroke={color(s, i)} fill={color(s, i)} fillOpacity={0.18}
              strokeWidth={2} dot={false} activeDot={{ r: 4 }} isAnimationActive={false} />
          ))}
        </AreaChart>
      ) : (
        <LineChart data={data} margin={{ top: 8, right: 12, left: 0, bottom: 0 }} onClick={click} style={style}>
          {common}
          {series.map((s, i) => (
            <Line key={s.key} type="monotone" dataKey={s.key} stroke={color(s, i)} strokeWidth={2} dot={false}
              activeDot={{ r: 4 }} isAnimationActive={false} />
          ))}
        </LineChart>
      )}
    </Frame>
  );
}

export function BarSeriesChart({ data, x, series, height = 260, horizontal = false, xFormat, yFormat, colorFor, label, stacked,
  categoryWidth = 96, onBarClick }: {
  data: Row[]; x: string; series: Series[]; height?: number; horizontal?: boolean; xFormat?: (v: unknown) => string;
  yFormat?: (v: number) => string; colorFor?: (row: Row) => string | undefined; label: string; stacked?: boolean;
  categoryWidth?: number; onBarClick?: (row: Row) => void;
}) {
  if (!data.length) return <Empty title="Nothing to show" hint="No values in the chosen period." />;
  return (
    <Frame height={height} label={label}>
      <BarChart data={data} layout={horizontal ? "vertical" : "horizontal"} barCategoryGap="20%"
        margin={{ top: 8, right: 12, left: horizontal ? 8 : 0, bottom: 0 }}>
        <CartesianGrid stroke={GRID} vertical={horizontal} horizontal={!horizontal} />
        {horizontal ? (
          <>
            <XAxis type="number" {...axisProps} tickFormatter={yFormat} />
            <YAxis type="category" dataKey={x} {...axisProps} width={categoryWidth} interval={0}
              tickFormatter={xFormat as (v: unknown) => string} />
          </>
        ) : (
          <>
            <XAxis dataKey={x} {...axisProps} tickFormatter={xFormat as (v: unknown) => string} minTickGap={12} />
            <YAxis {...axisProps} tickFormatter={yFormat} width={64} />
          </>
        )}
        <Tooltip content={<ChartTooltip series={series} labelFormat={horizontal ? undefined : xFormat} />} cursor={{ fill: "#ffffff0d" }} />
        {series.length > 1 && <Legend wrapperStyle={{ fontSize: 12 }} formatter={legendLabel(series)} />}
        {series.map((s, i) => (
          <Bar key={s.key} dataKey={s.key} fill={s.color ?? SERIES[i % SERIES.length]} radius={stacked ? 0 : 4}
            stackId={stacked ? "s" : undefined} stroke="#111413" strokeWidth={stacked ? 2 : 0} isAnimationActive={false}
            onClick={onBarClick ? (_: unknown, j: number) => onBarClick(data[j]) : undefined}
            style={onBarClick ? { cursor: "pointer" } : undefined}>
            {colorFor && data.map((row, j) => <Cell key={j} fill={colorFor(row) ?? s.color ?? SERIES[i]} />)}
          </Bar>
        ))}
      </BarChart>
    </Frame>
  );
}
