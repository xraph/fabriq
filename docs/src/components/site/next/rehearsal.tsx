"use client";

import { Play, RotateCcw } from "lucide-react";
import { useState } from "react";
import type { rehearsal } from "@/content/whats-next";
import { CodeBlock, Facts } from "../blocks";
import { Button, named, Segmented } from "../controls";
import { fill } from "../rich";

/** What a command would change, before and after running it for real. */
export function Rehearsal({ copy }: { copy: typeof rehearsal }) {
  const [at, setAt] = useState(0);
  const [saved, setSaved] = useState(false);
  const change = copy.changes[at];
  return (
    <>
      <Segmented
        flush
        columns={3}
        label={copy.label}
        options={named(copy.changes.map(({ name }) => name))}
        isPressed={(index) => index === at}
        onPress={(index) => {
          setAt(index);
          setSaved(false);
        }}
      />
      <div className="pane pane-deep">
        <CodeBlock style={{ minHeight: 158 }}>{change.code}</CodeBlock>
      </div>
      <div className="pane pane-effects">
        <h2>{copy.heading}</h2>
        <div>
          <Facts facts={change.effects} />
        </div>
      </div>
      <div className="button-row button-row-ruled">
        <Button
          icon={saved ? RotateCcw : Play}
          onClick={() => setSaved(!saved)}
        >
          {saved ? copy.undo : copy.run}
        </Button>
        <span className="muted" role="status">
          {fill(saved ? copy.after : copy.before, change)}
        </span>
      </div>
    </>
  );
}
