/* The browser and the router put the reader back on Back and reload, with two
   gaps: an address with a #section can go to the section again, and the end of a
   glide can carry over to whatever is opened next. So every page, the docs
   included, keeps the reader's place for its history entry and puts them back
   there. A page that's opened in the middle of a glide is held where it should
   start. */

/* __NA is how Next.js knows its own entries */
type EntryState = { siteEntry?: string; __NA?: boolean } | null;

/** How long the browser may still move the page after it has loaded. */
const SETTLE = 400;
/** A page that loads slowly is let go after this, loaded or not. */
const LONGEST = 1500;
/** A busy computer can take longer than that to draw anything, and a glide or
    what's left of one only shows once it does. */
const FRAMES = 12;
/** It's there before a page has drawn this many frames. */
const GLIDE_ENDS = 2;
/** A scroll that hasn't begun after this isn't coming. */
const BEGINS = 300;
/* The reader is scrolling, or may be about to. A screen reader can move focus
   without any of the others. */
const TAKES_OVER = [
  "wheel",
  "touchmove",
  "keydown",
  "pointerdown",
  "focusin",
] as const;

/* While a page is still starting, React can stop these before they get to a
   listener on the window, so listen on the way down. */
const FIRST = { capture: true, passive: true };

/* These start a glide too, and it can take a few frames to show. */
const SCROLL_KEYS = [
  " ",
  "End",
  "Home",
  "PageDown",
  "PageUp",
  "ArrowDown",
  "ArrowUp",
];

/* Where the reader is in every entry this tab has shown, latest last. Browsers
   limit how often a page may write to its history, and Chrome drops what's
   written there on the way out, so only an entry's name goes in it. */
type Place = { y: number; width: number };
const places = new Map<string, Place>();
const STORED = "site-scrolls";
const MOST_STORED = 50;
let entries = 0;

const entryState = () => window.history.state as EntryState;
const entryName = () => entryState()?.siteEntry;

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

/** Goes in the page itself, to note where the page was when the reader first did
    something, in case that's before the scripts are there to see it. A busy page
    can hear of a scroll after it has moved, so it's where the page was last
    seen. */
export const NOTE_EARLY_INPUT = `{
  let seen = scrollY;
  addEventListener("scroll", () => { seen = scrollY }, { passive: true });
  for (const type of ${JSON.stringify(TAKES_OVER)})
    addEventListener(type, () => { window.readerBeganAt ??= seen },
      { capture: true, once: true, passive: true });
}`;
/* a click or a letter moves nothing */
const readerBeganAt = () =>
  (window as { readerBeganAt?: number }).readerBeganAt;

/* not every browser has this yet */
const browser = () => (window as { navigation?: Navigation }).navigation;

let frame = 0;
let letGo = () => {};
/* told when a hold ends by itself or the reader ends it */
let whenLetGo = () => {};
/* The page is scrolling, by a glide or by the reader, or is about to. When this
   is wrong, a page can be held that needn't be, for two frames whatever the
   reader does. */
let moving = false;
/* whether it was when the reader last left a page. The next one can take a while
   to be drawn. */
let leftMoving = false;
let begin = 0;

/** A link or a key is about to scroll the page. The first scroll event comes a
    frame or more later, or never when there's nowhere to go. */
function expectScroll() {
  const started = performance.now();
  let drawn = 0;
  const wait = (now: number) => {
    drawn += 1;
    if (now - started > BEGINS && drawn >= FRAMES) moving = false;
    else begin = requestAnimationFrame(wait);
  };
  moving = true;
  cancelAnimationFrame(begin);
  begin = requestAnimationFrame(wait);
}

/** Keeps the page where `put` puts it until it has loaded and settled, or the
    reader takes over. */
function hold(put: () => void) {
  letGo();
  const gliding = moving || leftMoving;
  leftMoving = false;
  const started = performance.now();
  let drawn = 0;
  let settled = 0;
  let touched = false;

  const stop = () => {
    cancelAnimationFrame(frame);
    frame = 0;
    letGo = () => {};
    window.removeEventListener("popstate", giveWay);
    for (const type of TAKES_OVER) {
      window.removeEventListener(type, onInput, FIRST);
    }
  };
  const giveWay = () => {
    stop();
    whenLetGo();
  };
  /* the second press of a double click can come before the glide has ended */
  const onInput = () => {
    if (gliding && drawn < GLIDE_ENDS) touched = true;
    else giveWay();
  };
  const keep = (now: number) => {
    drawn += 1;
    put();
    if (document.readyState === "complete") settled ||= now;
    const over = now - started > LONGEST || (settled && now - settled > SETTLE);
    if ((over && drawn >= FRAMES) || (touched && drawn >= GLIDE_ENDS)) {
      giveWay();
    } else {
      frame = requestAnimationFrame(keep);
    }
  };

  letGo = stop;
  window.addEventListener("popstate", giveWay);
  for (const type of TAKES_OVER) {
    window.addEventListener(type, onInput, FIRST);
  }
  put();
  frame = requestAnimationFrame(keep);
}

/* a scroll to where the page already is would still stop the reader's own */
function putAt(y: number) {
  if (Math.abs(window.scrollY - y) > 1) {
    window.scrollTo({ top: y, behavior: "instant" });
  }
}

/** Puts a page that was just opened at its top, or at the #section in its
    address, and holds it there if a glide could still move it. */
export function holdAtStart() {
  /* the page before can still be held */
  letGo();
  const { hash } = window.location;
  /* Next.js leaves a page that's only a little way down where it is */
  if (!hash) putAt(0);
  if (!moving && !leftMoving) return;
  if (!hash) {
    hold(() => putAt(0));
    return;
  }
  const section = document.getElementById(hash.slice(1));
  if (!section) return;
  const top = () => section.getBoundingClientRect().top;
  section.scrollIntoView({ behavior: "instant" });
  /* what's above it can still grow */
  const start = top();
  hold(() => putAt(window.scrollY + top() - start));
}

/** Glides to a section when its link is followed. Everything else jumps. */
function glideToSection(event: MouseEvent) {
  const link = (event.target as Element).closest?.("a");
  if (!link?.hash || link.pathname !== window.location.pathname) return;
  letGo();
  expectScroll();
  const { dataset } = document.documentElement;
  dataset.gliding = "";
  /* a glide keeps going once it has begun */
  setTimeout(() => {
    delete dataset.gliding;
  }, BEGINS);
}

export function startScrolling() {
  /* the page on screen and its history entry. The address can be ahead of them
     while the next page loads. */
  let path = window.location.pathname;
  let entry = "";
  let pageState: EntryState = null;
  let isFirst = true;

  const enter = () => {
    if (entryState()?.__NA) pageState = entryState();
    entry = entryName() ?? "";
    if (entry) return;
    entries += 1;
    entry = `${performance.timeOrigin}-${entries}`;
    /* Next.js keeps its own state in here, so add to it. An ordinary #section
       link, like those in the docs, makes an entry without any, and Next.js
       can't go back to one from another page. */
    const state = { ...pageState, ...entryState(), siteEntry: entry };
    window.history.replaceState(state, "");
  };

  const keepPlace = () => {
    places.delete(entry);
    places.set(entry, {
      y: Math.round(window.scrollY),
      width: window.innerWidth,
    });
  };

  const open = () => {
    enter();
    holdAtStart();
    keepPlace();
  };

  const note = () => {
    if (frame || window.location.pathname !== path) return;
    /* following a #section link makes a new entry on the same page */
    if (!entryName()) enter();
    if (entryName() === entry) keepPlace();
  };

  /* A link from a #section to the page it's on makes a new entry too, without
     drawing the page again. Next.js is still busy when this is called. */
  const onEntry = (event: NavigationCurrentEntryChangeEvent) => {
    if (event.navigationType !== "push") return;
    queueMicrotask(() => {
      const { hash, pathname } = window.location;
      if (pathname === path && !hash && !entryName()) open();
    });
  };

  /* Back can be pressed before the browser has told of the last scroll. This
     comes just before it leaves the page. */
  const onNavigate = (event: NavigateEvent) => {
    if (event.navigationType === "traverse" && entryName() === entry) note();
  };

  const onScroll = () => {
    /* Next.js jumps to the top of a page itself, before it's told here */
    if (window.location.pathname !== path) return;
    expectScroll();
    /* not every browser says when a scroll has ended */
    if ("onscrollend" in window) cancelAnimationFrame(begin);
    note();
  };
  /* Safari says so after every frame of a glide that a key began */
  const onScrollEnd = () => {
    /* That jump ends too, and a glide can still be on its way. */
    if (window.location.pathname === path) moving = false;
    else if (moving) expectScroll();
  };
  const onKey = (event: KeyboardEvent) => {
    if (SCROLL_KEYS.includes(event.key)) expectScroll();
  };
  const onClick = (event: MouseEvent) => {
    note();
    leftMoving = moving;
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
    letGo();
    enter();
    const place = places.get(entry);
    if (place) hold(() => putAt(place.y));
  };

  /* A page that was just loaded can already be where it should: the reader has
     scrolled on, or is about to from the right place, or the window has another
     width and Chrome has found the same paragraph. */
  const isPlaced = () => {
    const place = places.get(entryName() ?? "");
    if (place && place.width !== window.innerWidth) return true;
    const from = readerBeganAt();
    if (from === undefined) return false;
    const isAt = (y: number) => Math.abs(window.scrollY - y) <= 1;
    return !isAt(from) || (place !== undefined && isAt(place.y));
  };

  const onPop = () => {
    leftMoving = moving;
    /* another page puts itself back once it is drawn */
    if (window.location.pathname === path) restore();
  };

  load();
  moving = false;
  leftMoving = false;
  whenLetGo = note;
  window.addEventListener("scroll", onScroll, { passive: true });
  window.addEventListener("scrollend", onScrollEnd, { passive: true });
  window.addEventListener("keydown", onKey, FIRST);
  window.addEventListener("pagehide", onLeave);
  window.addEventListener("popstate", onPop);
  browser()?.addEventListener("currententrychange", onEntry);
  browser()?.addEventListener("navigate", onNavigate);
  document.addEventListener("visibilitychange", onHide);
  document.addEventListener("click", onClick, { capture: true });

  return {
    /** Call when a page has been drawn. */
    arrive() {
      const isNew = window.location.pathname !== path && !entryName();
      path = window.location.pathname;
      /* on a slow connection the reader can have scrolled on by now */
      const stay = isFirst && isPlaced();
      isFirst = false;
      if (isNew) {
        open();
      } else if (stay) {
        enter();
        keepPlace();
      } else {
        restore();
      }
    },
    stop() {
      letGo();
      cancelAnimationFrame(begin);
      whenLetGo = () => {};
      window.removeEventListener("scroll", onScroll);
      window.removeEventListener("scrollend", onScrollEnd);
      window.removeEventListener("keydown", onKey, FIRST);
      window.removeEventListener("pagehide", onLeave);
      window.removeEventListener("popstate", onPop);
      browser()?.removeEventListener("currententrychange", onEntry);
      browser()?.removeEventListener("navigate", onNavigate);
      document.removeEventListener("visibilitychange", onHide);
      document.removeEventListener("click", onClick, { capture: true });
      delete document.documentElement.dataset.gliding;
    },
  };
}
