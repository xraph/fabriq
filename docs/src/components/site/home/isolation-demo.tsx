"use client";

import { Database, Layers } from "lucide-react";
import { useLayoutEffect, useRef, useState } from "react";
import type { isolation } from "@/content/home";
import { cn } from "@/lib/cn";
import { Window } from "../blocks";
import { Icon, named, Segmented } from "../controls";
import { prefersReducedMotion } from "../motion";
import { fill } from "../rich";

type Copy = typeof isolation;
type Store = { name: string; holds: readonly number[] };

function storesFor({ customers, levels }: Copy, level: number): Store[] {
  const { stores, each } = levels[level] as {
    stores?: Store[];
    each?: string;
  };
  if (stores) return stores;
  return customers.map((customer, index) => ({
    name: fill(each ?? "", { name: customer.toLowerCase() }),
    holds: [index],
  }));
}

/** Six customers, stored four ways. */
export function IsolationDemo({ copy }: { copy: Copy }) {
  const [level, setLevel] = useState(copy.starts);
  const chips = useRef(new Map<number, HTMLElement>());
  const before = useRef(new Map<number, DOMRect>());
  const stores = storesFor(copy, level);
  const { lead, text, name } = copy.levels[level];
  const isSchema = name === "Own schema";

  const pick = (next: number) => {
    before.current = new Map(
      [...chips.current].map(([id, chip]) => [
        id,
        chip.getBoundingClientRect(),
      ]),
    );
    setLevel(next);
  };

  /* each customer slides from the old store to the new one */
  // biome-ignore lint/correctness/useExhaustiveDependencies: runs when the level changes
  useLayoutEffect(() => {
    if (prefersReducedMotion()) return;
    for (const [id, chip] of chips.current) {
      const from = before.current.get(id);
      if (!from) continue;
      const to = chip.getBoundingClientRect();
      chip.animate(
        [
          {
            transform: `translate(${from.left - to.left}px,${from.top - to.top}px)`,
          },
          { transform: "none" },
        ],
        { duration: 520, easing: "cubic-bezier(.2,.7,.2,1)" },
      );
    }
    before.current.clear();
  }, [level]);

  return (
    <Window>
      <Segmented
        flush
        label={copy.label}
        options={named(copy.levels.map((l) => l.name))}
        isPressed={(index) => index === level}
        onPress={pick}
      />
      <div
        className="stores"
        style={{
          gridTemplateColumns: `repeat(${stores.length > 2 ? 2 : 1},minmax(0,1fr))`,
        }}
      >
        {stores.map((store) => (
          <div className="store" key={store.name}>
            <b>
              <Icon of={isSchema ? Layers : Database} />
              {store.name}
            </b>
            {store.holds.map((id) => (
              <span
                key={id}
                className={cn("chip", id === 0 && "chip-me")}
                ref={(chip) => {
                  if (!chip) return;
                  chips.current.set(id, chip);
                  /* the chip may already have moved to another store */
                  return () => {
                    if (chips.current.get(id) === chip) {
                      chips.current.delete(id);
                    }
                  };
                }}
              >
                {copy.customers[id]}
              </span>
            ))}
          </div>
        ))}
      </div>
      <p className="note muted">
        <span className="lead">{lead}</span> {text}
      </p>
    </Window>
  );
}
