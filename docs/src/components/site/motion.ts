"use client";

import { useSyncExternalStore } from "react";

/* Whether things on the page move by themselves. The reader's pause button and
   the system's reduced-motion setting both stop them. It lives outside React
   because the cloth's frame loop reads it too, and because a pause should last
   from one page to the next. */

const REDUCED = "(prefers-reduced-motion: reduce)";

let paused = false;
const listeners = new Set<() => void>();
let query: MediaQueryList | null = null;

const announce = () => {
  for (const listener of listeners) listener();
};

export function subscribeMotion(listener: () => void) {
  if (!query) {
    query = window.matchMedia(REDUCED);
    query.addEventListener("change", announce);
  }
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
    if (listeners.size === 0) {
      query?.removeEventListener("change", announce);
      query = null;
    }
  };
}

export const prefersReducedMotion = () => window.matchMedia(REDUCED).matches;
export const isPlaying = () => !paused && !prefersReducedMotion();

export function togglePaused() {
  paused = !paused;
  announce();
}

export const useReducedMotion = () =>
  useSyncExternalStore(subscribeMotion, prefersReducedMotion, () => false);

export const usePlaying = () =>
  useSyncExternalStore(subscribeMotion, isPlaying, () => true);
