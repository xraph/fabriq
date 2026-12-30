"use client";

import { useId, useState } from "react";
import type { recall } from "@/content/agents";
import { cn } from "@/lib/cn";
import { WindowHead } from "../blocks";
import { Segmented } from "../controls";
import { fill } from "../rich";

type Copy = typeof recall;

/** The constant in reciprocal rank fusion. */
const RRF = 60;
const GRAPH = 2;

/* score each row by its place in every source that is up, then take them best
   first until one doesn't fit */
function pack(copy: Copy, up: readonly boolean[], budget: number) {
  const answers = up.map((isUp, source) =>
    source === GRAPH ? isUp && (up[0] || up[1]) : isUp,
  );
  const ranked = copy.rows
    .map((row) => {
      const found = copy.sources.filter(
        (_, source) => answers[source] && row.ranks[source] > 0,
      );
      const score = row.ranks.reduce(
        (sum, rank, source) =>
          answers[source] && rank ? sum + 1 / (RRF + rank) : sum,
        0,
      );
      return { ...row, found, score };
    })
    .filter(({ score }) => score > 0)
    .sort((a, b) => b.score - a.score);

  let used = 0;
  let full = false;
  const rows = ranked.map((row) => {
    full ||= used + row.tokens > budget;
    if (!full) used += row.tokens;
    return { ...row, fits: !full };
  });
  return { rows, used, count: rows.filter(({ fits }) => fits).length };
}

function explain({ sources, notes }: Copy, up: readonly boolean[]) {
  const down = sources.filter((_, source) => !up[source]);
  if (down.length === sources.length) return notes.allDown;
  if (!up[0] && !up[1]) return notes.onlyGraph;
  if (!down.length) return notes.allUp;
  return fill(down.length > 1 ? notes.twoDown : notes.oneDown, {
    names: down.join(" and "),
  });
}

/** A question, a token budget, and the rows that make it into the answer. */
export function RecallBudget({ copy }: { copy: Copy }) {
  const [up, setUp] = useState<readonly boolean[]>(() =>
    copy.sources.map(() => true),
  );
  const [budget, setBudget] = useState(copy.budget.starts);
  const id = useId();
  const { rows, used, count } = pack(copy, up, budget);

  return (
    <>
      <WindowHead title={copy.question} aside={copy.customer} />
      <Segmented
        flush
        columns={3}
        label={copy.sourcesLabel}
        options={copy.sources.map((name, source) => ({
          id: name,
          label: up[source] ? name : fill(copy.offlineSource, { name }),
        }))}
        isPressed={(source) => up[source]}
        onPress={(source) => setUp(up.with(source, !up[source]))}
      />
      <div className="pane">
        <div className="range-label">
          <label htmlFor={id}>{copy.budget.label}</label>
          <span>{fill(copy.budget.used, { used, budget })}</span>
        </div>
        <input
          type="range"
          id={id}
          min={copy.budget.min}
          max={copy.budget.max}
          step={copy.budget.step}
          value={budget}
          onChange={(event) => setBudget(Number(event.target.value))}
          aria-valuetext={fill(copy.budget.spoken, { budget, count })}
        />
        <u className="meter">
          <i style={{ width: `${Math.min(100, (used / budget) * 100)}%` }} />
        </u>
      </div>
      <div className="pane pane-pack">
        <h2>
          {rows.length
            ? fill(copy.fits, { count, total: rows.length })
            : copy.none}
        </h2>
        <ul className="pack">
          {rows.map(({ name, text, tokens, found, score, fits }) => (
            <li key={name} className={cn(!fits && "left-out")}>
              <span>
                <b>{name}</b> <small>{text}</small>
                <br />
                <small>
                  {fits
                    ? fill(copy.foundBy, {
                        sources: found.join(", ").toLowerCase(),
                      })
                    : copy.leftOut}
                </small>
              </span>
              <em>{tokens}</em>
              <em>{score.toFixed(4)}</em>
            </li>
          ))}
        </ul>
      </div>
      <p className="note muted" role="status">
        {explain(copy, up)}
      </p>
    </>
  );
}
