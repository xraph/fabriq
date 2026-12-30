"use client";

import { useState } from "react";
import type { versionGate } from "@/content/how-it-works";
import { WindowHead } from "../blocks";
import { Button } from "../controls";
import { fill } from "../rich";

/** One search document that only accepts versions newer than its own. */
export function VersionGate({ copy }: { copy: typeof versionGate }) {
  const [held, setHeld] = useState(copy.starts);
  const [last, setLast] = useState<{ version: number; applied: boolean }>();
  const answer = last && (last.applied ? copy.applied : copy.skipped);

  const deliver = (version: number) => {
    const applied = version > held;
    if (applied) setHeld(version);
    setLast({ version, applied });
  };

  return (
    <>
      <WindowHead
        title={copy.title}
        aside={fill(copy.holds, { version: held })}
      />
      <div className="button-row">
        {copy.events.map(({ version, label }) => (
          <Button key={version} onClick={() => deliver(version)}>
            {label}
          </Button>
        ))}
      </div>
      <p className="note" role="status">
        {last && answer ? (
          <>
            <span className={last.applied ? "text-ok" : "text-gold"}>
              {fill(answer.lead, last)}
            </span>{" "}
            {fill(answer.text, { ...last, held })}
          </>
        ) : (
          copy.idle
        )}
      </p>
    </>
  );
}
