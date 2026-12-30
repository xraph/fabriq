import { Facts, LinkPair, SubHero, Tile } from "@/components/site/blocks";
import { ComparisonTable } from "@/components/site/comparison";
import { Attempts } from "@/components/site/enterprise/attempts";
import { Questionnaire } from "@/components/site/enterprise/questionnaire";
import { Rich } from "@/components/site/rich";
import { SitePage, siteMetadata } from "@/components/site/site-page";
import * as enterprise from "@/content/enterprise";

export const metadata = siteMetadata("enterprise", enterprise.frame);

export default function EnterprisePage() {
  const { attempts, levels, running } = enterprise;
  return (
    <SitePage frame={enterprise.frame}>
      <SubHero scene="enterprise" hero={enterprise.hero}>
        <Questionnaire copy={enterprise.questionnaire} />
      </SubHero>

      <section className="section">
        <div className="wrap">
          <h2 className="lede">
            <Rich>{attempts.title}</Rich>
          </h2>
          <Attempts copy={attempts} />
        </div>
      </section>

      <div className="band" id="levels">
        <div className="wrap">
          <h2 className="statement statement-split">
            <Rich>{levels.title}</Rich>
          </h2>
          <ComparisonTable wide table={levels.table} />
          <p className="muted table-note">{levels.note}</p>
        </div>
      </div>

      <section className="section">
        <div className="wrap">
          <h2>
            <Rich>{running.title}</Rich>
          </h2>
          <ul className="tiles">
            {running.tiles.map(({ title, text, command, facts }) => (
              <Tile key={title} title={title} text={text}>
                {command && <code className="command-line">{command}</code>}
                {facts && <Facts facts={facts} />}
              </Tile>
            ))}
          </ul>
          <LinkPair steps={enterprise.further} />
        </div>
      </section>
    </SitePage>
  );
}
