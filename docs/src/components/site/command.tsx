"use client";

import { Copy } from "lucide-react";
import { useEffect, useRef, useState } from "react";
import { site } from "@/content/site";
import { Button } from "./controls";

/** A shell command with a copy button. */
export function Command({ children }: { children: string }) {
  const [label, setLabel] = useState(site.copy.idle);
  const code = useRef<HTMLElement>(null);
  const timer = useRef<ReturnType<typeof setTimeout>>(undefined);
  useEffect(() => () => clearTimeout(timer.current), []);

  const copy = async () => {
    try {
      await navigator.clipboard.writeText(children);
      setLabel(site.copy.copied);
    } catch {
      /* no clipboard here, so leave the command selected */
      if (code.current) getSelection()?.selectAllChildren(code.current);
      setLabel(site.copy.selected);
    }
    clearTimeout(timer.current);
    timer.current = setTimeout(() => setLabel(site.copy.idle), 1600);
  };

  return (
    <div className="command">
      <code ref={code}>{children}</code>
      <Button icon={Copy} onClick={copy}>
        <span aria-live="polite">{label}</span>
      </Button>
    </div>
  );
}
