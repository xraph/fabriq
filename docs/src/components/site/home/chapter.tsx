import type { ReactNode } from "react";
import { NextReleaseTag } from "../blocks";
import { Cloth } from "../cloth/cloth";
import type { Scene } from "../cloth/scenes";
import { Rich } from "../rich";
import type { ChapterContent } from "./journey";

export function Chapter({
  content: { id, title, upcoming, points },
  scene,
  note,
  children,
}: {
  content: ChapterContent;
  /** The strip of cloth above the chapter where they're stacked. */
  scene: Scene;
  note?: ReactNode;
  children: ReactNode;
}) {
  return (
    <article className="chapter" id={id}>
      <Cloth scene={scene} className="chapter-cloth" />
      <div className="copy">
        <h2>
          <Rich>{title}</Rich>
        </h2>
        {upcoming && (
          <p>
            <NextReleaseTag />
          </p>
        )}
        {note}
        <ul className="points">
          {points.map((point) => (
            <li key={point.title}>
              <h3>
                {point.title}
                {point.upcoming && (
                  <>
                    {" "}
                    <NextReleaseTag />
                  </>
                )}
              </h3>
              <p>
                <Rich>{point.text}</Rich>
              </p>
            </li>
          ))}
        </ul>
      </div>
      <div className="chapter-demo">{children}</div>
    </article>
  );
}
