import type { Metadata } from "next";
import type { ReactNode } from "react";
import type { PageFrame } from "@/content/site";
import { site } from "@/content/site";
import { siteImageRoute } from "@/lib/shared";
import { Closing } from "./closing";
import { ClothPalette } from "./cloth/cloth";

/** Puts a page's dyes around it and the closing label after it. */
export function SitePage({
  frame,
  children,
}: {
  frame: PageFrame;
  children: ReactNode;
}) {
  return (
    <ClothPalette palette={frame.palette}>
      <main id="content" tabIndex={-1}>
        {children}
        <Closing title={frame.closing.title} />
      </main>
    </ClothPalette>
  );
}

export function siteMetadata(slug: string, { meta }: PageFrame): Metadata {
  const url = slug === "home" ? "/" : `/${slug}`;
  return {
    title: meta.title,
    description: meta.description,
    alternates: { canonical: url },
    openGraph: {
      url,
      title: meta.title,
      description: meta.description,
      siteName: site.name,
      type: "website",
      images: `${siteImageRoute}/${slug}/image.png`,
    },
  };
}
