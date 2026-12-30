"use client";

import { useState } from "react";
import type { writePolicy } from "@/content/agents";
import { Window } from "../blocks";
import { Button } from "../controls";
import { fill } from "../rich";

/** Tick what an agent may write, then watch it try. */
export function WritePolicy({ copy }: { copy: typeof writePolicy }) {
  const [allowed, setAllowed] = useState<readonly boolean[]>(() =>
    copy.rules.map((rule) => rule.allowed),
  );
  const [asked, setAsked] = useState(-1);
  const rule = copy.rules[asked];

  return (
    <Window>
      <div className="split split-plain">
        <div>
          <h3>{copy.allow}</h3>
          <div>
            {copy.rules.map((each, index) => (
              <label className="allow" key={each.ask}>
                <input
                  type="checkbox"
                  checked={allowed[index]}
                  onChange={(event) =>
                    setAllowed(allowed.with(index, event.target.checked))
                  }
                />
                <code>{fill(copy.rule, each)}</code>
              </label>
            ))}
          </div>
        </div>
        <div>
          <h3>{copy.asks}</h3>
          <div className="asks">
            {copy.rules.map((each, index) => (
              <Button key={each.ask} onClick={() => setAsked(index)}>
                {each.ask}
              </Button>
            ))}
          </div>
        </div>
      </div>
      <pre className="policy-answer">
        <code role="status">
          {!rule ? (
            <i>{copy.idle}</i>
          ) : allowed[asked] ? (
            <>
              <span className="text-ok">{copy.saved}</span>{" "}
              {fill(copy.savedAs, rule)}
            </>
          ) : (
            <span className="text-red">{fill(copy.refused, rule)}</span>
          )}
        </code>
      </pre>
    </Window>
  );
}
