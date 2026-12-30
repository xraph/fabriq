import { Server } from "lucide-react";
import type { ReactNode } from "react";
import {
  CodeBlock,
  LinkPair,
  Patch,
  SubHero,
  WidePatch,
  Window,
} from "@/components/site/blocks";
import { Icon } from "@/components/site/controls";
import { ConflictDemo } from "@/components/site/how/conflict-demo";
import { LiveQueryDemo } from "@/components/site/how/live-query";
import { StitchedThread } from "@/components/site/how/stitched-thread";
import { VersionGate } from "@/components/site/how/version-gate";
import { Rich } from "@/components/site/rich";
import { SitePage, siteMetadata } from "@/components/site/site-page";
import * as how from "@/content/how-it-works";

export const metadata = siteMetadata("how-it-works", how.frame);

function Step({
  title,
  text,
  children,
}: {
  title: string;
  text: string;
  children: ReactNode;
}) {
  return (
    <li>
      <div>
        <h3>{title}</h3>
        <p>{text}</p>
      </div>
      <div className="panel">{children}</div>
    </li>
  );
}

export default function HowItWorksPage() {
  const { steps, trouble } = how;
  return (
    <SitePage frame={how.frame}>
      <SubHero scene="how" hero={how.hero}>
        <LiveQueryDemo copy={how.liveQuery} />
      </SubHero>

      <section className="section">
        <div className="wrap">
          <h2 className="lede">
            <Rich>{steps.title}</Rich>
          </h2>
          <div className="steps">
            <StitchedThread />
            <ol>
              <Step {...steps.call}>
                <CodeBlock>{steps.call.code}</CodeBlock>
              </Step>
              <Step {...steps.commit}>
                <div className="transaction">
                  <span>{steps.commit.begin}</span>
                  {steps.commit.rows.map(({ table, row }) => (
                    <div key={table}>
                      <b>{table}</b>
                      {row}
                    </div>
                  ))}
                  <span>{steps.commit.commit}</span>
                </div>
              </Step>
              <Step {...steps.publish}>
                <ul className="copies workers">
                  {steps.publish.workers.map(({ name, state, leads }) => (
                    <li key={name}>
                      <Icon of={Server} />
                      <span>{name}</span>
                      <em className={leads ? "text-gold" : undefined}>
                        {state}
                      </em>
                    </li>
                  ))}
                </ul>
              </Step>
              <Step {...steps.gate}>
                <VersionGate copy={how.versionGate} />
              </Step>
              <Step {...steps.screens}>
                <CodeBlock>{steps.screens.code}</CodeBlock>
              </Step>
              <Step {...steps.wait}>
                <CodeBlock>{steps.wait.code}</CodeBlock>
              </Step>
            </ol>
          </div>
        </div>
      </section>

      <div className="band">
        <div className="wrap">
          <h2 className="statement statement-split">
            <Rich>{trouble.title}</Rich>
          </h2>
          <div className="quilt">
            <Patch {...trouble.conflict} size="wide" scene="slope">
              <ConflictDemo copy={how.conflict} />
            </Patch>
            <Patch
              title={trouble.stopped.title}
              text={trouble.stopped.text}
              scene="bank"
            >
              <Window>
                <div className="backlog">
                  {trouble.stopped.bars.map(({ label, count, share, tone }) => (
                    <div className="bar-row" key={label}>
                      <span>{label}</span>
                      <u>
                        <i
                          style={{
                            width: `${share}%`,
                            background: `var(--${tone})`,
                          }}
                        />
                      </u>
                      <em>{count}</em>
                    </div>
                  ))}
                </div>
                <p className="note note-short muted">
                  <Rich>{trouble.stopped.note}</Rich>
                </p>
              </Window>
            </Patch>
            <WidePatch {...trouble.drift} />
          </div>
        </div>
      </div>

      <div className="wrap wrap-spaced">
        <LinkPair steps={how.further} />
      </div>
    </SitePage>
  );
}
