"use client";

import { Pause, Play } from "lucide-react";
import { site } from "@/content/site";
import { Icon } from "./controls";
import { togglePaused, usePlaying, useReducedMotion } from "./motion";

/** Stops everything that moves by itself. Gone when the system already asks for that. */
export function MotionToggle() {
  const playing = usePlaying();
  if (useReducedMotion()) return null;
  return (
    <button type="button" onClick={togglePaused}>
      <Icon of={playing ? Pause : Play} />
      {playing ? site.motion.pause : site.motion.play}
    </button>
  );
}
