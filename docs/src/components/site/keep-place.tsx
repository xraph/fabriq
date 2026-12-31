"use client";

import { usePathname } from "next/navigation";
import { useEffect, useRef } from "react";
import { startScrolling } from "./scrolling";

/** Keeps the reader's place on every page. Goes after the page it's for, so the
    page has been drawn when this runs. */
export function KeepPlace() {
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

  return null;
}
