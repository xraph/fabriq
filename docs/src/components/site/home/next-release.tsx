"use client";

import { Play, RotateCcw } from "lucide-react";
import { useEffect, useId, useRef, useState } from "react";
import type { next } from "@/content/home";
import { Button } from "../controls";
import { usePlaying } from "../motion";
import { fill } from "../rich";

type Copy = typeof next;

/** One invoice, dragged back through its versions. */
export function HistoryDemo({ copy }: { copy: Copy["history"] }) {
  const [at, setAt] = useState(copy.starts);
  const id = useId();
  const { date, state } = copy.versions[at];
  return (
    <>
      <span className="muted">
        {fill(copy.when, { version: at + 1, date })}
      </span>
      <span className="history-state">{state}</span>
      <label className="visually-hidden" htmlFor={id}>
        {copy.label}
      </label>
      <input
        type="range"
        id={id}
        min={0}
        max={copy.versions.length - 1}
        value={at}
        onChange={(event) => setAt(Number(event.target.value))}
        aria-valuetext={fill(copy.spoken, { version: at + 1, state })}
      />
    </>
  );
}

/* tickets moving along the board, a few at a time */
function shift(counts: number[], start: number[]) {
  const from = Math.floor(Math.random() * (counts.length - 1));
  const moved = 1 + Math.floor(Math.random() * 3);
  if (counts[from] - moved <= 8 || counts[from + 1] + moved >= 56) return start;
  return counts
    .with(from, counts[from] - moved)
    .with(from + 1, counts[from + 1] + moved);
}

/** Counts by status that change while you watch. */
export function TotalsDemo({ copy }: { copy: Copy["totals"] }) {
  const start = copy.counts.map(({ count }) => count);
  const [counts, setCounts] = useState(start);
  const playing = usePlaying();
  const box = useRef<HTMLDivElement>(null);

  // biome-ignore lint/correctness/useExhaustiveDependencies: `start` never changes
  useEffect(() => {
    if (!playing || !box.current) return;
    let visible = false;
    const sees = new IntersectionObserver(([entry]) => {
      visible = entry.isIntersecting;
    });
    sees.observe(box.current);
    const timer = setInterval(() => {
      if (visible) setCounts((before) => shift(before, start));
    }, 1700);
    return () => {
      sees.disconnect();
      clearInterval(timer);
    };
  }, [playing]);

  return (
    <div ref={box}>
      {copy.counts.map(({ label }, index) => (
        <div className="bar-row" key={label}>
          <span>{label}</span>
          <u>
            <i style={{ width: `${counts[index] * 1.7}%` }} />
          </u>
          <em>{counts[index]}</em>
        </div>
      ))}
    </div>
  );
}

/** A receipt that failed three times, waiting for someone to send it again. */
export function ReplayDemo({ copy }: { copy: Copy["reactions"] }) {
  const [sent, setSent] = useState(false);
  return (
    <>
      {[1, 2, 3].map((n) => (
        <div className="fact" key={n}>
          <span>{fill(copy.attempt, { n })}</span>
          {n < 3 ? (
            <span className="text-red">{copy.failed}</span>
          ) : (
            <span className={sent ? "text-ok" : "text-gold"} role="status">
              {sent ? copy.sent : copy.parked}
            </span>
          )}
        </div>
      ))}
      <Button icon={sent ? RotateCcw : Play} onClick={() => setSent(!sent)}>
        {sent ? copy.reset : copy.replay}
      </Button>
    </>
  );
}
