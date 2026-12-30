"use client";

import { useId, useState } from "react";
import type { questionnaire } from "@/content/enterprise";
import { cn } from "@/lib/cn";
import { WindowHead } from "../blocks";
import { fill } from "../rich";

/** A buyer's form that ticks itself off as you read the answers. */
export function Questionnaire({ copy }: { copy: typeof questionnaire }) {
  const { questions } = copy;
  const [open, setOpen] = useState(0);
  const [seen, setSeen] = useState<ReadonlySet<number>>(() => new Set([0]));
  const id = useId();

  const toggle = (index: number) => {
    setOpen(index === open ? -1 : index);
    setSeen(new Set(seen).add(index));
  };

  return (
    <>
      <WindowHead
        title={copy.title}
        aside={fill(copy.progress, {
          seen: seen.size,
          total: questions.length,
        })}
      />
      <ul className="questionnaire">
        {questions.map(({ question, answer, proof }, index) => (
          <li key={question}>
            <button
              type="button"
              className={cn(seen.has(index) && "seen")}
              aria-expanded={index === open}
              aria-controls={`${id}-${index}`}
              onClick={() => toggle(index)}
            >
              <span>{question}</span>
            </button>
            <div
              className="answer"
              id={`${id}-${index}`}
              hidden={index !== open}
            >
              <p>{answer}</p>
              <code>{proof}</code>
            </div>
          </li>
        ))}
      </ul>
    </>
  );
}
