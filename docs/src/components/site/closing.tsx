import { closing } from "@/content/site";
import { Cloth } from "./cloth/cloth";
import { Command } from "./command";
import { GoLogo, PostgresLogo } from "./logos";
import { Rich } from "./rich";

/** The woven label sewn to the end of every page. */
export function Closing({ title }: { title: string }) {
  return (
    <Cloth scene="closing" className="closing" id="start">
      <div className="label">
        <div>
          <p className="wordmark" aria-hidden="true">
            {closing.wordmark}
          </p>
          <h2>
            <Rich>{title}</Rich>
          </h2>
          <p>{closing.note}</p>
        </div>
        <ul>
          <li>
            <h3>
              <GoLogo className="icon-go" />
              {closing.today.title}
            </h3>
            <Command>{closing.today.command}</Command>
            <p>
              <Rich>{closing.today.text}</Rich>
            </p>
          </li>
          <li>
            <h3>
              <PostgresLogo />
              {closing.next.title}
            </h3>
            <Command>{closing.next.command}</Command>
            <p>
              <Rich>{closing.next.text}</Rich>
            </p>
          </li>
        </ul>
      </div>
    </Cloth>
  );
}
