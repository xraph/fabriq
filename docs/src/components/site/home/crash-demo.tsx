"use client";

import { Power, Radio, RotateCcw, Search } from "lucide-react";
import { useEffect, useState } from "react";
import type { crash } from "@/content/home";
import { cn } from "@/lib/cn";
import { CodeBlock } from "../blocks";
import { Button, Icon } from "../controls";
import { PostgresLogo } from "../logos";
import { prefersReducedMotion } from "../motion";

const ICONS = [
  <PostgresLogo key="row" />,
  <Icon key="search" of={Search} />,
  <Icon key="screens" of={Radio} />,
];

/** Two handlers saving the same ticket, and a button that kills the pod halfway. */
export function CrashDemo({ copy }: { copy: typeof crash }) {
  const [crashed, setCrashed] = useState(false);
  /* how many of the deliveries have landed; the first is the save itself */
  const [landed, setLanded] = useState(copy.deliveries.length);
  const recovering = landed < copy.deliveries.length;

  useEffect(() => {
    if (!crashed || !recovering) return;
    const timer = setTimeout(
      () => setLanded(landed + 1),
      landed === 1 ? 1800 : 700,
    );
    return () => clearTimeout(timer);
  }, [crashed, recovering, landed]);

  const toggle = () => {
    setLanded(crashed || prefersReducedMotion() ? copy.deliveries.length : 1);
    setCrashed(!crashed);
  };

  return (
    <div className="split">
      <div>
        <h3>{copy.today}</h3>
        <ul className="calls">
          {copy.calls.map((call, index) => {
            const lost = crashed && index > 0;
            return (
              <li key={call} className={cn(lost && "lost")}>
                <code>{call}</code>
                <em>{lost ? copy.lost : copy.done}</em>
              </li>
            );
          })}
        </ul>
      </div>
      <div>
        <h3>{copy.withFabriq}</h3>
        <CodeBlock>{copy.code}</CodeBlock>
        <ul className="deliveries">
          {copy.deliveries.map((name, index) => {
            const waiting = index >= landed;
            const arrived = index === 0 ? copy.saved : copy.delivered;
            return (
              <li key={name} className={cn(waiting && "waiting")}>
                {ICONS[index]}
                <span>{name}</span>
                <em>{waiting ? copy.waiting : arrived}</em>
              </li>
            );
          })}
        </ul>
      </div>
      <p>
        <span role="status">{crashed ? copy.after : copy.before}</span>
        <Button icon={crashed ? RotateCcw : Power} onClick={toggle}>
          {crashed ? copy.reset : copy.crash}
        </Button>
      </p>
    </div>
  );
}
