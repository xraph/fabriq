"use client";

import type { ReactNode } from "react";
import { cn } from "@/lib/cn";
import { usePlaying } from "./motion";

/** The element every rule in site.css is scoped to. */
export function SiteRoot({
  className,
  children,
}: {
  className: string;
  children: ReactNode;
}) {
  const playing = usePlaying();

  return (
    <div
      className={cn("site", className)}
      data-motion={playing ? undefined : "off"}
    >
      {children}
    </div>
  );
}
