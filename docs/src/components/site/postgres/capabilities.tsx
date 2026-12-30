"use client";

import { useState } from "react";
import type { capabilities } from "@/content/postgres";
import { CodeBlock } from "../blocks";
import { named, Segmented } from "../controls";

/** The Go for each capability, over the SQL that Postgres runs for it. */
export function Capabilities({ copy }: { copy: typeof capabilities }) {
  const [at, setAt] = useState(copy.starts);
  const { go, sql, note } = copy.list[at];
  return (
    <>
      <Segmented
        flush
        columns={4}
        label={copy.label}
        options={named(copy.list.map(({ name }) => name))}
        isPressed={(index) => index === at}
        onPress={setAt}
      />
      <div className="pane">
        <h2>{copy.goHeading}</h2>
        <CodeBlock style={{ minHeight: 118 }}>{go}</CodeBlock>
      </div>
      <div className="pane pane-deep">
        <h2>{copy.sqlHeading}</h2>
        <CodeBlock style={{ minHeight: 210 }}>{sql}</CodeBlock>
      </div>
      <p className="note muted" role="status">
        {note}
      </p>
    </>
  );
}
