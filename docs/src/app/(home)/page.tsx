import Image from "next/image";
import {
  Caption,
  CodeBlock,
  Facts,
  HeroActions,
  Patch,
  Tile,
  Window,
  WindowHead,
} from "@/components/site/blocks";
import { Cloth } from "@/components/site/cloth/cloth";
import { ComparisonTable } from "@/components/site/comparison";
import { ButtonLink } from "@/components/site/controls";
import { Chapter } from "@/components/site/home/chapter";
import { CrashDemo } from "@/components/site/home/crash-demo";
import {
  EngineConfig,
  EngineConfigProvider,
  EngineNote,
} from "@/components/site/home/engine-config";
import { HelpDesk } from "@/components/site/home/help-desk";
import { IsolationDemo } from "@/components/site/home/isolation-demo";
import { Journey } from "@/components/site/home/journey";
import {
  HistoryDemo,
  ReplayDemo,
  TotalsDemo,
} from "@/components/site/home/next-release";
import { RebuildDemo } from "@/components/site/home/rebuild-demo";
import { RecallDemo } from "@/components/site/home/recall-demo";
import {
  ClickHouseLogo,
  DuckDbLogo,
  ElasticsearchLogo,
  FalkorDbLogo,
  OpenSearchLogo,
  PostgresLogo,
  ReactLogo,
  RedisLogo,
  TimescaleLogo,
} from "@/components/site/logos";
import { Rich } from "@/components/site/rich";
import { SitePage, siteMetadata } from "@/components/site/site-page";
import * as home from "@/content/home";

export const metadata = siteMetadata("home", home.frame);

const ENGINE_LOGOS = {
  Postgres: PostgresLogo,
  Redis: RedisLogo,
  Elasticsearch: ElasticsearchLogo,
  OpenSearch: OpenSearchLogo,
  FalkorDB: FalkorDbLogo,
  TimescaleDB: TimescaleLogo,
  ClickHouse: ClickHouseLogo,
  DuckDB: DuckDbLogo,
};

export default function HomePage() {
  const { hero, enterprise, next, compare } = home;
  return (
    <SitePage frame={home.frame}>
      <Cloth scene="home" className="hero" carriesPulse>
        <div className="hero-copy">
          <h1>{hero.title}</h1>
          <p>{hero.text}</p>
          <HeroActions actions={hero.actions} />
        </div>
        <HelpDesk copy={home.desk} />
      </Cloth>
      <div className="wrap">
        <Caption>{hero.caption}</Caption>
        <ul className="engines" aria-label={home.engines.label}>
          {home.engines.names.map((name) => {
            const Logo = ENGINE_LOGOS[name];
            return (
              <li key={name}>
                <Logo />
                {name}
              </li>
            );
          })}
        </ul>
      </div>

      <Journey
        {...home.journey}
        chapters={[home.write, home.postgres, home.agents].map(
          ({ id, tab }) => ({ id, tab }),
        )}
      >
        <Chapter content={home.write} scene="ridge">
          <CrashDemo copy={home.crash} />
        </Chapter>
        <EngineConfigProvider copy={home.engineConfig}>
          <Chapter content={home.postgres} scene="valley" note={<EngineNote />}>
            <EngineConfig />
          </Chapter>
        </EngineConfigProvider>
        <Chapter content={home.agents} scene="slope">
          <RecallDemo copy={home.recall} />
        </Chapter>
      </Journey>

      <div className="band" id="enterprise">
        <div className="wrap">
          <h2 className="statement">
            <Rich>{enterprise.title}</Rich>
          </h2>
          <div className="quilt">
            <Patch
              {...enterprise.isolation}
              size="wide"
              scene="bank"
              low={false}
            >
              <IsolationDemo copy={home.isolation} />
            </Patch>
            <Patch
              title={enterprise.rebuild.title}
              text={enterprise.rebuild.text}
              extra={<CodeBlock>{enterprise.rebuild.code}</CodeBlock>}
              scene="slope"
              low={false}
            >
              <RebuildDemo copy={home.rebuild} />
            </Patch>
            <Patch
              title={enterprise.admin.title}
              text={enterprise.admin.text}
              scene="crest"
              bleed
            >
              <Window>
                <Image
                  className="screenshot"
                  src="/admin-console.png"
                  width={1440}
                  height={900}
                  alt={enterprise.admin.screenshot}
                />
              </Window>
            </Patch>
            <Patch
              title={enterprise.clients.title}
              text={enterprise.clients.text}
              size="wide"
              scene="hollow"
              bleed
            >
              <Window>
                <WindowHead title={enterprise.clients.file}>
                  <ReactLogo />
                </WindowHead>
                <CodeBlock className="code-pad">
                  {enterprise.clients.code}
                </CodeBlock>
              </Window>
            </Patch>
          </div>
        </div>
      </div>

      <section className="section" id="next">
        <div className="wrap">
          <h2>
            <Rich>{next.title}</Rich>
          </h2>
          <ul className="tiles">
            <Tile {...next.simulate}>
              <Facts facts={next.simulate.facts} />
            </Tile>
            <Tile {...next.history}>
              <HistoryDemo copy={next.history} />
            </Tile>
            <Tile {...next.totals}>
              <TotalsDemo copy={next.totals} />
            </Tile>
            <Tile {...next.branch}>
              <svg
                className="branch-mini"
                viewBox="0 0 300 140"
                role="img"
                aria-label={next.branch.drawing}
              >
                <path d="M8 104H292" />
                <path
                  className="branch-path"
                  d="M70 104C112 104 104 44 150 44H284"
                />
                <rect x="65" y="99" width="10" height="10" fill="#f3f2ef" />
                <rect x="205" y="99" width="10" height="10" fill="#f3f2ef" />
                <rect x="185" y="39" width="10" height="10" fill="#efb866" />
                <rect x="255" y="39" width="10" height="10" fill="#efb866" />
                <text x="150" y="24">
                  {next.branch.copy}
                </text>
                <text x="8" y="134">
                  {next.branch.live}
                </text>
              </svg>
            </Tile>
            <Tile {...next.reactions}>
              <ReplayDemo copy={next.reactions} />
            </Tile>
            <Tile {...next.once}>
              <Facts facts={next.once.rows} />
            </Tile>
          </ul>
          <p className="more">
            <ButtonLink href={next.more.href}>{next.more.label}</ButtonLink>
          </p>
        </div>
      </section>

      <section className="section section-joined" id="compare">
        <div className="wrap">
          <h2>
            <Rich>{compare.title}</Rich>
          </h2>
          <ComparisonTable table={compare.table} />
          <p className="more">
            <ButtonLink href={compare.more.href}>
              {compare.more.label}
            </ButtonLink>
          </p>
        </div>
      </section>
    </SitePage>
  );
}
