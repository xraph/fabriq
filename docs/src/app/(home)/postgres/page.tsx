import {
  CodeBlock,
  LinkPair,
  Patch,
  SubHero,
  Tile,
  WidePatch,
  Window,
} from "@/components/site/blocks";
import { ComparisonTable } from "@/components/site/comparison";
import { Capabilities } from "@/components/site/postgres/capabilities";
import { Rich } from "@/components/site/rich";
import { SitePage, siteMetadata } from "@/components/site/site-page";
import * as postgres from "@/content/postgres";

export const metadata = siteMetadata("postgres", postgres.frame);

export default function PostgresPage() {
  const { laptop, outgrow, limits } = postgres;
  return (
    <SitePage frame={postgres.frame}>
      <SubHero scene="postgres" hero={postgres.hero}>
        <Capabilities copy={postgres.capabilities} />
      </SubHero>

      <section className="section">
        <div className="wrap columns">
          <h2>
            <Rich>{laptop.title}</Rich>
          </h2>
          <div className="muted">
            {laptop.text.map((paragraph) => (
              <p key={paragraph}>
                <Rich>{paragraph}</Rich>
              </p>
            ))}
          </div>
        </div>
        <div className="wrap">
          <ul className="tiles cols-4">
            {laptop.tables.map(({ names, title, text }) => (
              <Tile key={title} title={title} text={text}>
                {names.map((name) => (
                  <code key={name}>{name}</code>
                ))}
              </Tile>
            ))}
          </ul>
        </div>
      </section>

      <div className="band">
        <div className="wrap">
          <h2 className="statement statement-split">
            <Rich>{outgrow.title}</Rich>
          </h2>
          <div className="quilt">
            <Patch
              title={outgrow.search.title}
              text={outgrow.search.text}
              scene="valley"
            >
              <Window>
                <CodeBlock className="code-roomy">
                  {outgrow.search.code}
                </CodeBlock>
              </Window>
            </Patch>
            <Patch
              title={outgrow.graph.title}
              text={outgrow.graph.text}
              size="wide"
              scene="ridge"
            >
              <Window>
                <CodeBlock className="code-roomy">
                  {outgrow.graph.code}
                </CodeBlock>
              </Window>
            </Patch>
            <WidePatch {...outgrow.swap} />
          </div>
        </div>
      </div>

      <section className="section" id="limits">
        <div className="wrap">
          <h2>
            <Rich>{limits.title}</Rich>
          </h2>
          <ComparisonTable table={limits.table} />
          <LinkPair steps={postgres.further} />
        </div>
      </section>
    </SitePage>
  );
}
