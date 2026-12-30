import type { BaseLayoutProps } from "fumadocs-ui/layouts/shared";
import { FabriqMark } from "@/components/site/logos";
import { appName, docsRoute, gitConfig } from "./shared";

export function baseOptions(): BaseLayoutProps {
  return {
    nav: {
      title: (
        <span className="inline-flex items-center gap-2.5">
          <FabriqMark className="size-5" />
          <span className="font-semibold tracking-tight">{appName}</span>
        </span>
      ),
    },
    links: [
      {
        text: "Docs",
        url: docsRoute,
      },
    ],
    githubUrl: `https://github.com/${gitConfig.user}/${gitConfig.repo}`,
  };
}
