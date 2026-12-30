"use client";

import { useState } from "react";
import type { attempts } from "@/content/enterprise";
import { CodeBlock } from "../blocks";

/** Five ways to reach another customer's rows, and what each one gets. */
export function Attempts({ copy }: { copy: typeof attempts }) {
  const [at, setAt] = useState(copy.starts);
  const { code, refused, result, why } = copy.list[at];
  return (
    <div className="attempts">
      <div>
        <ul className="attempt-list" aria-label={copy.label}>
          {copy.list.map(({ name }, index) => (
            <li key={name}>
              <button
                type="button"
                aria-pressed={index === at}
                onClick={() => setAt(index)}
              >
                {name}
              </button>
            </li>
          ))}
        </ul>
      </div>
      <div className="attempt-result" role="status">
        <CodeBlock>{code}</CodeBlock>
        <div className={refused ? "text-red" : "text-ok"}>
          <code>{result}</code>
        </div>
        <p className="muted">{why}</p>
      </div>
    </div>
  );
}
