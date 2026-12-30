"use client";

import { usePathname } from "next/navigation";
import { type ReactNode, useEffect, useRef } from "react";
import { cn } from "@/lib/cn";
import { usePlaying } from "./motion";
import { startScrolling } from "./scrolling";

/** The element every rule in site.css is scoped to. */
export function SiteRoot({
  className,
  children,
}: {
  className: string;
  children: ReactNode;
}) {
  const playing = usePlaying();

  const pathname = usePathname();
  const scrolling = useRef<ReturnType<typeof startScrolling> | null>(null);

  useEffect(() => {
    const started = startScrolling();
    scrolling.current = started;
    return () => {
      scrolling.current = null;
      started.stop();
    };
  }, []);

  // biome-ignore lint/correctness/useExhaustiveDependencies: runs when the page changes
  useEffect(() => scrolling.current?.arrive(), [pathname]);

  return (
    <div
      className={cn("site", className)}
      data-motion={playing ? undefined : "off"}
    >
      {children}
    </div>
  );
}
