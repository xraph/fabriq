"use client";

import { Play, RotateCcw } from "lucide-react";
import { useEffect, useState } from "react";
import type { rebuild } from "@/content/home";
import { cn } from "@/lib/cn";
import { Window, WindowHead } from "../blocks";
import { Button } from "../controls";
import { prefersReducedMotion } from "../motion";
import { fill } from "../rich";

const BLOCKS = Array.from({ length: 80 }, (_, block) => block);

function Blocks({ filled }: { filled: number }) {
  return (
    <div className="blocks" aria-hidden="true">
      {BLOCKS.map((block) => (
        <i key={block} className={cn(block < filled && "filled")} />
      ))}
    </div>
  );
}

/** A search index filling up beside the one people are using. */
export function RebuildDemo({ copy }: { copy: typeof rebuild }) {
  const [filled, setFilled] = useState(46);
  const [running, setRunning] = useState(false);
  const done = filled >= BLOCKS.length;

  useEffect(() => {
    if (!running || done) return;
    const timer = setTimeout(() => setFilled(filled + 1), 36);
    return () => clearTimeout(timer);
  }, [running, done, filled]);

  const run = () => {
    if (running && !done) return;
    setRunning(true);
    if (prefersReducedMotion()) setFilled(BLOCKS.length);
    else if (done) setFilled(0);
  };

  return (
    <Window className={cn(done && "switched")}>
      <WindowHead
        title={copy.title}
        aside={<span role="status">{done ? copy.switched : copy.running}</span>}
      />
      <div className="rebuild">
        <div className="index index-old">
          <div>
            <code>{copy.oldCopy}</code>
            <span className={done ? "muted" : "text-ok"}>
              {done ? copy.unused : copy.serving}
            </span>
          </div>
          <Blocks filled={BLOCKS.length} />
        </div>
        <div className="index">
          <div>
            <code>{copy.newCopy}</code>
            <span className={done ? "text-ok" : "muted"}>
              {done
                ? copy.serving
                : fill(copy.filled, {
                    percent: Math.round((filled / BLOCKS.length) * 100),
                  })}
            </span>
          </div>
          <Blocks filled={filled} />
        </div>
        <Button icon={done ? RotateCcw : Play} onClick={run}>
          {done ? copy.again : copy.run}
        </Button>
      </div>
    </Window>
  );
}
