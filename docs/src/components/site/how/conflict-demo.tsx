"use client";

import { useState } from "react";
import type { conflict } from "@/content/how-it-works";
import { Window } from "../blocks";
import { Button } from "../controls";
import { fill } from "../rich";

/** Two people with the same version open. Whoever saves second is refused. */
export function ConflictDemo({ copy }: { copy: typeof conflict }) {
  /* who has pressed save, in order */
  const [saves, setSaves] = useState<string[]>([]);
  const [winner] = saves;

  const save = (name: string) =>
    setSaves((before) => (before.includes(name) ? before : [...before, name]));

  return (
    <Window>
      <div className="split split-plain">
        {copy.editors.map((editor) => (
          <div key={editor.name}>
            <h3>{editor.heading}</h3>
            <Button onClick={() => save(editor.name)}>{editor.save}</Button>
            <p className="save-result" role="status">
              {winner === editor.name ? (
                <span className="text-ok">{copy.saved}</span>
              ) : (
                saves.includes(editor.name) && (
                  <code className="text-red">{copy.refused}</code>
                )
              )}
            </p>
          </div>
        ))}
      </div>
      <div className="window-head window-foot">
        <span>{winner ? fill(copy.after, { name: winner }) : copy.before}</span>
        <span className="muted">
          <button
            type="button"
            className="text-button"
            onClick={() => setSaves([])}
          >
            {copy.reset}
          </button>
        </span>
      </div>
    </Window>
  );
}
