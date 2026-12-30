"use client";

import { useId, useState } from "react";
import type { quiz } from "@/content/compare";
import { WindowHead } from "../blocks";
import { named, Segmented } from "../controls";

type Copy = typeof quiz;

function suggest(
  results: Copy["results"],
  [manyWriters, hasCopies, manyCustomers, fixedCode]: readonly boolean[],
) {
  if (manyWriters || fixedCode) {
    if (hasCopies) {
      return manyCustomers ? results.captureForMany : results.captureForOne;
    }
    if (!manyCustomers) return results.plainForOne;
    return fixedCode ? results.plainForManyFixedCode : results.plainForMany;
  }
  if (hasCopies) {
    return manyCustomers ? results.fabriqForMany : results.fabriqForOne;
  }
  return manyCustomers ? results.fabriqLater : results.notNeeded;
}

/** Four questions, and an honest suggestion. */
export function Quiz({ copy }: { copy: Copy }) {
  const [answers, setAnswers] = useState<readonly number[]>(() =>
    copy.questions.map(({ starts }) => starts),
  );
  const id = useId();
  const result = suggest(
    copy.results,
    answers.map((answer) => answer === 1),
  );

  return (
    <>
      <WindowHead title={copy.title} />
      {copy.questions.map((each, index) => (
        <div className="quiz-row" key={each.id}>
          <span id={`${id}-${each.id}`}>{each.question}</span>
          <Segmented
            labelledBy={`${id}-${each.id}`}
            options={named(each.answers)}
            isPressed={(answer) => answer === answers[index]}
            onPress={(answer) => setAnswers(answers.with(index, answer))}
          />
        </div>
      ))}
      <div className="pane pane-deep pane-result" role="status">
        <h3>{copy.suggestion}</h3>
        <p className="suggestion">{result.title}</p>
        <p className="muted">{result.text}</p>
      </div>
    </>
  );
}
