import type { ReactNode } from "react";
import { SiteLink } from "./site-link";

const TAG = /<br>|<(\/?)(a|b|code|i|mark|s|span)(?: href="([^"]*)")?>/g;

type Open = { tag: string; href: string; children: ReactNode[] };

function element({ tag, href, children }: Open, key: number): ReactNode {
  if (tag === "a") {
    return (
      <SiteLink key={key} href={href}>
        {children}
      </SiteLink>
    );
  }
  const Tag = tag as "b" | "code" | "i" | "mark" | "s" | "span";
  return <Tag key={key}>{children}</Tag>;
}

/**
 * Turns the inline tags allowed in the content files into elements. Anything
 * else in the string, such as a `<-[:OWNS]-` in a query, stays as text.
 */
export function Rich({ children }: { children: string }) {
  const open: Open[] = [{ tag: "", href: "", children: [] }];
  let from = 0;
  for (const match of children.matchAll(TAG)) {
    const inside = open[open.length - 1];
    if (match.index > from) {
      inside.children.push(children.slice(from, match.index));
    }
    from = match.index + match[0].length;
    if (match[0] === "<br>") {
      inside.children.push(<br key={match.index} />);
    } else if (!match[1]) {
      open.push({ tag: match[2], href: match[3] ?? "", children: [] });
    } else if (open.length > 1 && inside.tag === match[2]) {
      open.pop();
      open[open.length - 1].children.push(element(inside, match.index));
    } else {
      throw new Error(`Unexpected ${match[0]} in "${children}"`);
    }
  }
  if (open.length > 1) {
    throw new Error(`<${open[1].tag}> is never closed in "${children}"`);
  }
  if (from < children.length) open[0].children.push(children.slice(from));
  return <>{open[0].children}</>;
}

/** Puts values into the {names} of a content string. */
export function fill(template: string, values: object): string {
  const known = new Map<string, unknown>(Object.entries(values));
  return template.replace(/\{(\w+)\}/g, (whole, name: string) =>
    known.has(name) ? String(known.get(name)) : whole,
  );
}
