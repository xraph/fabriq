/* The browser and the router put the reader back on Back and reload, with two
   gaps: an address with a #section can go to the section again, and pressing
   Back while the page is gliding to one lets the glide finish. So the site also
   keeps the reader's place for each history entry and puts them back there. */

type Place = { y: number; width: number };
type EntryState = { siteEntry?: string } | null;

/** How long the browser may still move the page after it has loaded. */
const SETTLE = 400;
/** A page that loads slowly is let go after this, loaded or not. */
const LONGEST = 1500;
/* a screen reader can move focus without any of the others */
const TAKES_OVER = [
  "wheel",
  "touchmove",
  "keydown",
  "pointerdown",
  "focusin",
] as const;

/* Where the reader is in every entry this tab has shown, latest last. Browsers
   limit how often a page may write to its history, and Chrome drops what's
   written there on the way out, so only an entry's name goes in it. */
const places = new Map<string, Place>();
const STORED = "site-places";
const MOST_STORED = 50;
let entries = 0;

const entryName = () => (window.history.state as EntryState)?.siteEntry;

/** Reads what the tab kept over a reload. Storage can be turned off. */
function load() {
  try {
    const stored = JSON.parse(sessionStorage.getItem(STORED) ?? "[]");
    for (const [name, place] of stored) {
      if (!places.has(name)) places.set(name, place);
    }
  } catch {}
}

function store() {
  try {
    const latest = [...places].slice(-MOST_STORED);
    sessionStorage.setItem(STORED, JSON.stringify(latest));
  } catch {}
}

/** Glides to a section when its link is followed. Everything else jumps. */
function glideToSection(event: MouseEvent) {
  const link = (event.target as Element).closest?.("a");
  if (!link?.hash || link.pathname !== window.location.pathname) return;
  const { dataset } = document.documentElement;
  dataset.gliding = "";
  /* a glide keeps going once it has begun */
  setTimeout(() => {
    delete dataset.gliding;
  }, 300);
}

export function startScrolling() {
  let frame = 0;
  /* the page on screen and its history entry. The address can be ahead of them
     while the next page loads. */
  let path = window.location.pathname;
  let entry = "";

  const enter = () => {
    entry = entryName() ?? "";
    if (!entry) {
      entries += 1;
      entry = `${performance.timeOrigin}-${entries}`;
      /* Next.js keeps its own state in here, so add to it */
      const state = { ...window.history.state, siteEntry: entry };
      window.history.replaceState(state, "");
    }
  };

  /** Whether the current entry belongs to what's on screen. */
  const isCurrent = () => {
    if (window.location.pathname !== path) return false;
    /* following a #section link makes a new entry on the same page */
    if (!entryName()) enter();
    return entryName() === entry;
  };

  const stopRestoring = () => {
    cancelAnimationFrame(frame);
    frame = 0;
  };

  const note = () => {
    if (frame || !isCurrent()) return;
    places.delete(entry);
    places.set(entry, {
      y: Math.round(window.scrollY),
      width: window.innerWidth,
    });
  };

  const onClick = (event: MouseEvent) => {
    note();
    glideToSection(event);
  };
  const onHide = () => {
    if (document.visibilityState === "hidden") store();
  };
  const onLeave = () => {
    note();
    store();
  };

  const restore = () => {
    stopRestoring();
    enter();
    const place = places.get(entry);
    if (!place || place.width !== window.innerWidth) return;
    const started = performance.now();
    let settled = 0;
    const hold = (now: number) => {
      if (Math.abs(window.scrollY - place.y) > 1) {
        window.scrollTo({ top: place.y, behavior: "instant" });
      }
      if (document.readyState === "complete") settled ||= now;
      const done =
        now - started > LONGEST || (settled && now - settled > SETTLE);
      frame = done ? 0 : requestAnimationFrame(hold);
    };
    hold(started);
  };

  const onPop = () => {
    if (window.location.pathname === path) {
      restore();
      return;
    }
    /* another page puts itself back once it is drawn */
    stopRestoring();
  };

  load();
  window.addEventListener("scroll", note, { passive: true });
  window.addEventListener("pagehide", onLeave);
  window.addEventListener("popstate", onPop);
  document.addEventListener("visibilitychange", onHide);
  document.addEventListener("click", onClick, { capture: true });
  for (const type of TAKES_OVER) {
    window.addEventListener(type, stopRestoring, { passive: true });
  }

  return {
    /** Call when a page has been drawn. */
    arrive() {
      path = window.location.pathname;
      restore();
    },
    stop() {
      stopRestoring();
      /* the docs don't keep places, and a reload there would lose these */
      store();
      window.removeEventListener("scroll", note);
      window.removeEventListener("pagehide", onLeave);
      window.removeEventListener("popstate", onPop);
      document.removeEventListener("visibilitychange", onHide);
      document.removeEventListener("click", onClick, { capture: true });
      for (const type of TAKES_OVER) {
        window.removeEventListener(type, stopRestoring);
      }
      delete document.documentElement.dataset.gliding;
    },
  };
}
