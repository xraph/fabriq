import { RecallBudget } from "@/components/site/agents/recall-budget";
import { WritePolicy } from "@/components/site/agents/write-policy";
import {
  CodeBlock,
  Facts,
  LinkPair,
  NextReleaseTag,
  Patch,
  SubHero,
  Tile,
  Window,
} from "@/components/site/blocks";
import { Rich } from "@/components/site/rich";
import { SitePage, siteMetadata } from "@/components/site/site-page";
import * as agents from "@/content/agents";

export const metadata = siteMetadata("agents", agents.frame);

export default function AgentsPage() {
  const { picking, writing, models } = agents;
  const { rehearse, tenant, tools } = writing;
  return (
    <SitePage frame={agents.frame}>
      <SubHero scene="agents" hero={agents.hero}>
        <RecallBudget copy={agents.recall} />
      </SubHero>

      <section className="section">
        <div className="wrap">
          <h2>
            <Rich>{picking.title}</Rich>
          </h2>
          <ul className="tiles cols-4">
            <Tile {...picking.look}>
              <Facts facts={picking.look.facts} />
            </Tile>
            <Tile {...picking.rank}>
              <code className="formula">{picking.rank.formula}</code>
              <p className="formula-note">{picking.rank.note}</p>
            </Tile>
            <Tile {...picking.fresh}>
              <Facts facts={picking.fresh.facts} />
            </Tile>
            <Tile {...picking.stop}>
              <Facts facts={picking.stop.facts} />
            </Tile>
          </ul>
        </div>
      </section>

      <div className="band">
        <div className="wrap">
          <h2 className="statement statement-split">
            <Rich>{writing.title}</Rich>
          </h2>
          <div className="quilt">
            <Patch {...writing.policy} size="wide" scene="bank">
              <WritePolicy copy={agents.writePolicy} />
            </Patch>
            <Patch
              title={rehearse.title}
              text={rehearse.text}
              tag={<NextReleaseTag />}
              scene="ridge"
            >
              <Window className="ledger">
                <Facts facts={rehearse.facts} />
              </Window>
            </Patch>
            <Patch title={tenant.title} text={tenant.text} scene="hollow">
              <Window>
                <CodeBlock className="code-roomy">{tenant.code}</CodeBlock>
              </Window>
            </Patch>
            <Patch title={tools.title} text={tools.text} size="wide">
              <ul className="tools">
                {tools.list.map(({ name, text, upcoming }) => (
                  <li key={name} className={upcoming ? "tool-next" : undefined}>
                    <code>{name}</code>
                    {text}
                    {upcoming && (
                      <span className="visually-hidden">{tools.upcoming}</span>
                    )}
                  </li>
                ))}
              </ul>
            </Patch>
          </div>
        </div>
      </div>

      <section className="section">
        <div className="wrap columns">
          <div>
            <h2>
              <Rich>{models.title}</Rich>
            </h2>
            <p className="muted under-heading">{models.text}</p>
          </div>
          <div className="panel">
            <CodeBlock>{models.code}</CodeBlock>
          </div>
        </div>
        <div className="wrap">
          <LinkPair steps={agents.further} />
        </div>
      </section>
    </SitePage>
  );
}
