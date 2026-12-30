/* What every page of the product site shares.

   Copy in this folder is plain data. Strings may hold a few inline tags, which
   the <Rich> component turns into elements: <a href="">, <b>, <br>, <code>,
   <i>, <mark>, <s> and <span>. In a heading, <span> is the quieter half. In
   code, <b> is the part to notice and <i> is a comment. {names} in braces are
   filled in by the demo that shows the string. */

import type { Palette } from "@/components/site/cloth/scenes";
import { docsRoute, gitConfig } from "@/lib/shared";

const github = `https://github.com/${gitConfig.user}/${gitConfig.repo}`;

export const links = {
  home: "/",
  docs: docsRoute,
  github,
  releases: `${github}/releases`,
  issues: `${github}/issues`,
  quickStart: `${github}#quick-start`,
  admin: "https://github.com/xraph/fabriq-admin",
  goReference: "https://pkg.go.dev/github.com/xraph/fabriq",
};

export type Action = { label: string; href: string };

/** The parts every page has around its own content. */
export type PageFrame = {
  meta: { title: string; description: string };
  palette: Palette;
  closing: { title: string };
};

export const productPages: Action[] = [
  { label: "How it works", href: "/how-it-works" },
  { label: "Just Postgres", href: "/postgres" },
  { label: "Agents", href: "/agents" },
  { label: "Enterprise", href: "/enterprise" },
  { label: "What's next", href: "/whats-next" },
  { label: "Compare", href: "/compare" },
];

export const site = {
  name: "Fabriq",
  menu: "Menu",
  skip: "Skip to content",
  github: "GitHub",
  start: { label: "Get started", href: "#start" },
  readDocs: { label: "Read the docs", href: links.docs },
  nextRelease: "Next release",
  simulated: "Simulated in your browser with example data",
  motion: { pause: "Pause motion", play: "Play motion" },
  copy: { idle: "Copy", copied: "Copied", selected: "Selected" },
};

export const closing = {
  wordmark: "fabriq",
  note: "Made in Go. Open source, Apache 2.0.",
  today: {
    title: "Today",
    command: "go get github.com/xraph/fabriq@latest",
    text: `You'll need Go 1.26, Postgres and Redis. The <a href="${links.quickStart}">quick start</a> gives you both databases in Docker and a program you can run.`,
  },
  next: {
    title: "Next release, Postgres only",
    command: 'fabriq dev --dsn "$DATABASE_URL"',
    text: `Sets up Fabriq's tables, starts the worker and serves the admin API on your laptop. <a href="${links.releases}">Watch the releases</a> to know when it's out.`,
  },
};

export const footer = {
  license: "Open source, Apache 2.0",
  columns: [
    { title: "Product", links: productPages },
    {
      title: "Learn",
      links: [
        { label: "Docs", href: links.docs },
        { label: "Go reference", href: links.goReference },
      ],
    },
    {
      title: "Project",
      links: [
        { label: "GitHub", href: links.github },
        { label: "Releases", href: links.releases },
        { label: "Issues", href: links.issues },
      ],
    },
  ],
};
