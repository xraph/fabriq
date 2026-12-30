import { generate as DefaultImage } from "fumadocs-ui/og";
import { notFound } from "next/navigation";
import { ImageResponse } from "next/og";
import * as agents from "@/content/agents";
import * as compare from "@/content/compare";
import * as enterprise from "@/content/enterprise";
import * as home from "@/content/home";
import * as how from "@/content/how-it-works";
import * as postgres from "@/content/postgres";
import * as next from "@/content/whats-next";
import { appName } from "@/lib/shared";

export const revalidate = false;

/* by the slug each page gives to siteMetadata() */
const pages = new Map(
  Object.entries({
    home: home.hero,
    "how-it-works": how.hero,
    postgres: postgres.hero,
    agents: agents.hero,
    enterprise: enterprise.hero,
    "whats-next": next.hero,
    compare: compare.hero,
  }),
);

export async function GET(
  _req: Request,
  { params }: RouteContext<"/og/site/[page]/image.png">,
) {
  const { page } = await params;
  const hero = pages.get(page);
  if (!hero) notFound();

  return new ImageResponse(
    <DefaultImage title={hero.title} description={hero.text} site={appName} />,
    {
      width: 1200,
      height: 630,
    },
  );
}

export function generateStaticParams() {
  return [...pages.keys()].map((page) => ({ page }));
}
