import { Check, type LucideIcon, X } from "lucide-react";
import {
  CodeBlock,
  Facts,
  LinkPair,
  Patch,
  SubHero,
  Tile,
} from "@/components/site/blocks";
import { Quiz } from "@/components/site/compare/quiz";
import { ComparisonTable } from "@/components/site/comparison";
import { Icon } from "@/components/site/controls";
import { Rich } from "@/components/site/rich";
import { SitePage, siteMetadata } from "@/components/site/site-page";
import * as compare from "@/content/compare";
import { cn } from "@/lib/cn";

export const metadata = siteMetadata("compare", compare.frame);

function Points({
  points,
  icon,
  className,
}: {
  points: readonly string[];
  icon: LucideIcon;
  className?: string;
}) {
  return (
    <ul className={cn("checks", className)}>
      {points.map((point) => (
        <li key={point}>
          <Icon of={icon} />
          <span>{point}</span>
        </li>
      ))}
    </ul>
  );
}

export default function ComparePage() {
  const { ways, fit, moving } = compare;
  return (
    <SitePage frame={compare.frame}>
      <SubHero scene="compare" hero={compare.hero}>
        <Quiz copy={compare.quiz} />
      </SubHero>

      <section className="section" id="table">
        <div className="wrap">
          <h2>
            <Rich>{ways.title}</Rich>
          </h2>
          <ComparisonTable table={ways.table} />
        </div>
      </section>

      <div className="band">
        <div className="wrap">
          <div className="quilt">
            <Patch
              title={fit.good.title}
              size="wide"
              extra={<Points points={fit.good.points} icon={Check} />}
            />
            <Patch
              title={fit.bad.title}
              extra={
                <Points
                  points={fit.bad.points}
                  icon={X}
                  className="checks-no"
                />
              }
            />
          </div>
        </div>
      </div>

      <section className="section">
        <div className="wrap">
          <h2>
            <Rich>{moving.title}</Rich>
          </h2>
          <ul className="tiles">
            <Tile {...moving.table}>
              <Facts facts={moving.table.facts} />
            </Tile>
            <Tile {...moving.entity}>
              <CodeBlock className="code-small">{moving.entity.code}</CodeBlock>
            </Tile>
            <Tile {...moving.writes}>
              <Facts facts={moving.writes.facts} />
            </Tile>
          </ul>
          <LinkPair steps={compare.further} />
        </div>
      </section>
    </SitePage>
  );
}
