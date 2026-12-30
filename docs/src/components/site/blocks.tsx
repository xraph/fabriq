import type { CSSProperties, ReactNode } from "react";
import type { Action } from "@/content/site";
import { site } from "@/content/site";
import { cn } from "@/lib/cn";
import { Cloth } from "./cloth/cloth";
import type { Scene } from "./cloth/scenes";
import { ButtonLink } from "./controls";
import { MotionToggle } from "./motion-toggle";
import { Rich } from "./rich";
import { SiteLink } from "./site-link";

export function CodeBlock({
  children,
  className,
  style,
}: {
  children: string;
  className?: string;
  style?: CSSProperties;
}) {
  return (
    <pre className={className} style={style}>
      <code>
        <Rich>{children}</Rich>
      </code>
    </pre>
  );
}

export function NextReleaseTag() {
  return <span className="tag">{site.nextRelease}</span>;
}

/** The app window that sits on the cloth. */
export function Window({
  className,
  children,
}: {
  className?: string;
  children: ReactNode;
}) {
  return <div className={cn("window", className)}>{children}</div>;
}

export function WindowHead({
  title,
  aside,
  children,
}: {
  title: ReactNode;
  aside?: ReactNode;
  children?: ReactNode;
}) {
  return (
    <div className="window-head">
      {children}
      {title}
      {aside !== undefined && <span className="muted">{aside}</span>}
    </div>
  );
}

/** The line under the opening picture, with the control that stops it moving. */
export function Caption({ children }: { children: string }) {
  return (
    <div className="caption">
      <span>{children}</span>
      <MotionToggle />
    </div>
  );
}

export type Hero = {
  title: string;
  text: string;
  /** The page is about something that isn't out yet. */
  upcoming?: boolean;
  actions: [Action, Action];
  caption: string;
};

export function HeroActions({ actions }: { actions: Hero["actions"] }) {
  return (
    <div className="actions">
      <ButtonLink primary href={actions[0].href}>
        {actions[0].label}
      </ButtonLink>
      <ButtonLink href={actions[1].href}>{actions[1].label}</ButtonLink>
    </div>
  );
}

/* how far each window tucks under the fold, on wide and narrow screens */
const TUCKS: Partial<Record<Scene, [string, string]>> = {
  how: ["92px", "78px"],
  enterprise: ["46px", "78px"],
  compare: ["46px", "78px"],
};

/** The top of every page but home: words on the left, a demo on the right. */
export function SubHero({
  scene,
  hero,
  children,
}: {
  scene: Scene;
  hero: Hero;
  children: ReactNode;
}) {
  const [wide, narrow] = TUCKS[scene] ?? [];
  return (
    <>
      <Cloth
        scene={scene}
        className="hero hero-sub"
        style={
          { "--tuck-wide": wide, "--tuck-narrow": narrow } as CSSProperties
        }
      >
        <div className="sub-hero">
          <div>
            <h1>{hero.title}</h1>
            <p>{hero.text}</p>
            {hero.upcoming && <NextReleaseTag />}
            <HeroActions actions={hero.actions} />
          </div>
          <Window>{children}</Window>
        </div>
      </Cloth>
      <div className="wrap">
        <Caption>{hero.caption}</Caption>
      </div>
    </>
  );
}

export type Copy = { title: string; text: string };

/** One square of the quilt. Children go on cloth unless `scene` is left out. */
export function Patch({
  title,
  text,
  tag,
  size = "narrow",
  scene,
  bleed = false,
  low = true,
  children,
  extra,
}: Partial<Copy> & {
  title: string;
  tag?: ReactNode;
  size?: "narrow" | "wide";
  scene?: Scene;
  /** Let the window run off the bottom right corner. */
  bleed?: boolean;
  low?: boolean;
  children?: ReactNode;
  /** Goes under the text, off the cloth. */
  extra?: ReactNode;
}) {
  return (
    <div className={cn("patch", size === "wide" && "patch-wide")}>
      <div className="copy">
        <h3>
          {title}
          {tag && <> {tag}</>}
        </h3>
        {text && (
          <p className="muted">
            <Rich>{text}</Rich>
          </p>
        )}
        {extra}
      </div>
      {scene ? (
        <Cloth
          scene={scene}
          className={cn(bleed && "cloth-bleed", low && !bleed && "cloth-low")}
        >
          {children}
        </Cloth>
      ) : (
        children
      )}
    </div>
  );
}

/** A patch across the whole quilt, words beside code. */
export function WidePatch({
  id,
  title,
  text,
  code,
}: {
  id?: string;
  title: string;
  text: readonly string[];
  code: string;
}) {
  return (
    <div className="patch patch-full">
      <div className="columns" id={id}>
        <div className="copy">
          <h3>{title}</h3>
          {text.map((paragraph) => (
            <p className="muted" key={paragraph}>
              <Rich>{paragraph}</Rich>
            </p>
          ))}
        </div>
        <CodeBlock>{code}</CodeBlock>
      </div>
    </div>
  );
}

export function Tile({
  title,
  text,
  children,
}: Copy & { children: ReactNode }) {
  return (
    <li>
      <div className="tile-demo">{children}</div>
      <h3>{title}</h3>
      <p>{text}</p>
    </li>
  );
}

/** One line of a small ledger. `name` and `value` may hold inline tags. */
export type Fact = {
  /** Only needed when two lines have the same name. */
  id?: string;
  name: string;
  value?: string;
  tone?: "text-ok" | "text-red" | "muted";
  /** Sets the whole line back. */
  quiet?: boolean;
};

export function Facts({ facts }: { facts: readonly Fact[] }) {
  return facts.map(({ id, name, value, tone, quiet }) => (
    <div className={cn("fact", quiet && "muted")} key={id ?? name}>
      <span>
        <Rich>{name}</Rich>
      </span>
      {value !== undefined && (
        <span className={tone}>
          <Rich>{value}</Rich>
        </span>
      )}
    </div>
  ));
}

export type NextStep = { title: string; text: string; href: string };

/** Two large links to the pages worth reading next. */
export function LinkPair({ steps }: { steps: readonly NextStep[] }) {
  return (
    <div className="link-pair">
      {steps.map((step) => (
        <SiteLink href={step.href} key={step.href}>
          {step.title}
          <span>{step.text}</span>
        </SiteLink>
      ))}
    </div>
  );
}
