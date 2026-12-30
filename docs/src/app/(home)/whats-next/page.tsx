import {
  CodeBlock,
  Facts,
  LinkPair,
  Patch,
  SubHero,
  WidePatch,
  Window,
} from "@/components/site/blocks";
import { Rehearsal } from "@/components/site/next/rehearsal";
import { Rich } from "@/components/site/rich";
import { SitePage, siteMetadata } from "@/components/site/site-page";
import * as release from "@/content/whats-next";

export const metadata = siteMetadata("whats-next", release.frame);

export default function WhatsNextPage() {
  const { upgrade, kit, main, unfinished } = release;
  return (
    <SitePage frame={release.frame}>
      <SubHero scene="next" hero={release.hero}>
        <Rehearsal copy={release.rehearsal} />
      </SubHero>

      <section className="section">
        <div className="wrap">
          <h2>{upgrade.title}</h2>
          <ul className="feature-list">
            {upgrade.features.map(({ title, text, code }) => (
              <li key={title}>
                <div>
                  <h3>{title}</h3>
                  <p>
                    <Rich>{text}</Rich>
                  </p>
                </div>
                <div className="panel">
                  <CodeBlock>{code}</CodeBlock>
                </div>
              </li>
            ))}
          </ul>
        </div>
      </section>

      <div className="band">
        <div className="wrap">
          <h2 className="statement statement-split">
            <Rich>{kit.title}</Rich>
          </h2>
          <div className="quilt">
            <Patch
              title={kit.history.title}
              text={kit.history.text}
              scene="slope"
            >
              <Window>
                <CodeBlock className="code-roomy">{kit.history.code}</CodeBlock>
              </Window>
            </Patch>
            <Patch
              title={kit.branch.title}
              text={kit.branch.text}
              size="wide"
              scene="ridge"
            >
              <Window>
                <div className="branch-captions">
                  <span>{kit.branch.copy}</span>
                  <svg
                    className="branch-drawing"
                    viewBox="0 56 560 122"
                    role="img"
                    aria-label={kit.branch.drawing}
                  >
                    <path d="M20 160H540" />
                    <path
                      className="branch-path"
                      d="M140 160C210 160 200 74 280 74H520"
                    />
                    <rect x="134" y="154" width="12" height="12" />
                    <rect x="380" y="154" width="12" height="12" />
                    <rect
                      className="branch-dot"
                      x="330"
                      y="68"
                      width="12"
                      height="12"
                    />
                    <rect
                      className="branch-dot"
                      x="450"
                      y="68"
                      width="12"
                      height="12"
                    />
                  </svg>
                  <span>{kit.branch.live}</span>
                </div>
              </Window>
            </Patch>
            <Patch
              title={kit.react.title}
              text={kit.react.text}
              size="wide"
              scene="bank"
            >
              <Window>
                <CodeBlock className="code-roomy">{kit.react.code}</CodeBlock>
              </Window>
            </Patch>
            <Patch
              title={kit.policy.title}
              text={kit.policy.text}
              scene="crest"
            >
              <Window>
                <CodeBlock className="code-roomy">{kit.policy.code}</CodeBlock>
              </Window>
            </Patch>
            <WidePatch {...kit.python} />
            <Patch title={kit.totals.title} text={kit.totals.text} scene="bank">
              <Window className="ledger">
                <Facts facts={kit.totals.facts} />
              </Window>
            </Patch>
            <Patch
              title={kit.schema.title}
              text={kit.schema.text}
              size="wide"
              scene="hollow"
            >
              <Window>
                <CodeBlock className="code-roomy">{kit.schema.code}</CodeBlock>
              </Window>
            </Patch>
          </div>
        </div>
      </div>

      <section className="section" id="main">
        <div className="wrap columns">
          <div>
            <h2>
              <Rich>{main.title}</Rich>
            </h2>
            <p className="muted under-heading">{main.text}</p>
          </div>
          <div className="panel">
            <CodeBlock>{main.code}</CodeBlock>
          </div>
        </div>
        <div className="wrap columns columns-spaced">
          <h2>{unfinished.title}</h2>
          <p className="muted">
            <Rich>{unfinished.text}</Rich>
          </p>
        </div>
        <div className="wrap">
          <LinkPair steps={release.further} />
        </div>
      </section>
    </SitePage>
  );
}
