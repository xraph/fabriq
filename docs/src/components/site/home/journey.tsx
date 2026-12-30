"use client";

import {
  type MouseEvent,
  type ReactNode,
  useEffect,
  useId,
  useRef,
} from "react";
import { Cloth, type ClothHandle } from "../cloth/cloth";
import { JOURNEY_SKIES, mixSky } from "../cloth/scenes";
import { isPlaying, subscribeMotion } from "../motion";

export type ChapterContent = {
  id: string;
  tab: string;
  title: string;
  upcoming?: boolean;
  points: readonly { title: string; text: string; upcoming?: boolean }[];
};

/** Height of the bar that stays at the top of the page. */
const BAR = 78;
/* how far through the scroll each chapter comes to rest */
const STOPS = [0.06, 0.5, 0.94];

const clamp = (value: number) => Math.min(1, Math.max(0, value));
const ease = (value: number) => value * value * (3 - 2 * value);
const trip = (progress: number, from: number, to: number) =>
  ease(clamp((progress - from) / (to - from)));
/** Chapters passed so far: three rests with two trips between them. */
const travelled = (progress: number) =>
  trip(progress, 0.2, 0.42) + trip(progress, 0.58, 0.8);

const windowSize = () => `${window.innerWidth}x${window.innerHeight}`;

/** What the reader is looking at, so a resize can put them back. */
type Place = {
  /** Set while the journey is pinned and under the reader. */
  progress: number | null;
  /** Set while the pinned journey is scrolling in or out: which of its edges is on screen, and where. */
  edge: { side: "top" | "bottom"; y: number } | null;
  /** What is under the reader's eye and everything around it, innermost
      first, with how far down each the eye is. A demo can replace the first
      few while it plays. */
  around: { element: Element; share: number }[];
  /** Where on screen the eye is. */
  y: number;
};

/* Marks a history entry whose #chapter has been visited. Going back to it or
   reloading it is the browser's to restore. */
type EntryState = { journeyVisited?: boolean } | null;

const chapterVisited = () =>
  Boolean((window.history.state as EntryState)?.journeyVisited);

function markVisited(hash = window.location.hash) {
  /* browsers limit how often a page may write to its history */
  if (chapterVisited() && hash === window.location.hash) return;
  window.history.replaceState(
    { ...window.history.state, journeyVisited: true },
    "",
    hash,
  );
}

type Parts = {
  section: HTMLElement;
  rail: HTMLElement;
  seam: HTMLElement;
  guide: SVGPathElement;
  sewn: SVGPathElement;
  needle: SVGGElement;
  cloth: ClothHandle | null;
};

/* site.css decides whether the journey is pinned, so the page is its final
   height from the first paint. This moves what is inside it, and steps in only
   when a chapter turns out taller than the window. */
function startJourney(parts: Parts) {
  const { section, rail, seam, guide, sewn, needle, cloth } = parts;
  const chapters = [...rail.children] as HTMLElement[];
  const tabs = [...seam.querySelectorAll("a")];
  let pinned = false;
  let target = 0;
  let shown = 0;
  let threadLength = 0;
  let frame = 0;
  let size = windowSize();
  let place: Place | null = null;
  /* where a resize left the page. Until the reader scrolls away from it their
     place stays as it was, so any number of resizes add up to nothing. */
  let held: number | null = null;

  const range = () => section.offsetHeight - window.innerHeight + BAR;
  const read = () =>
    clamp((BAR - section.getBoundingClientRect().top) / range());

  const move = () => {
    const x = travelled(shown);
    const width = chapters[0].offsetWidth;
    const step = width + window.innerWidth * 0.05;
    const side = (window.innerWidth - width) / 2;
    rail.style.transform = `translateX(${side - x * step}px)`;

    const leaving = Math.min(1, Math.floor(x));
    const cameraX = -7 + x * 6.4 + shown * 2;
    cloth?.update({
      from: [cameraX, 3.7, 5.2],
      to: [cameraX + 0.4, 0.9, -6],
      sky: mixSky(
        JOURNEY_SKIES[leaving],
        JOURNEY_SKIES[leaving + 1],
        x - leaving,
      ),
    });

    /* the needle sits on the thread between the first tab and the last */
    const needleX = window.innerWidth * (0.2 + 0.3 * x);
    let low = 0;
    let high = threadLength;
    for (let i = 0; i < 16; i++) {
      const middle = (low + high) / 2;
      if (guide.getPointAtLength(middle).x < needleX) low = middle;
      else high = middle;
    }
    const at = guide.getPointAtLength(low);
    const ahead = guide.getPointAtLength(Math.min(threadLength, low + 2));
    const angle = Math.atan2(ahead.y - at.y, ahead.x - at.x) * 20 - 5;
    needle.setAttribute(
      "transform",
      `translate(${at.x},${at.y}) rotate(${angle})`,
    );
    needle.style.visibility = "visible";
    sewn.style.clipPath = `inset(-20px calc(100% - ${Math.max(0, at.x - 4)}px) -20px 0)`;
    tabs.forEach((tab, index) => {
      if (index === Math.round(x)) tab.setAttribute("aria-current", "true");
      else tab.removeAttribute("aria-current");
    });
  };

  const jump = () => {
    target = read();
    shown = target;
    move();
    if (!isPlaying()) cloth?.redraw();
  };

  const glide = () => {
    const left = target - shown;
    shown = Math.abs(left) < 0.0004 ? target : shown + left * 0.2;
    move();
    /* the cloth has stopped drawing itself, but it still has to follow */
    if (!isPlaying()) cloth?.redraw();
    frame = shown === target ? 0 : requestAnimationFrame(glide);
    /* another chapter has slid under the reader's eye since the last scroll */
    if (!frame && held === null) track();
  };

  /** Works out which layout applies, and prepares the pinned one. */
  const fit = () => {
    delete section.dataset.stacked;
    pinned =
      getComputedStyle(section).getPropertyValue("--pinned").trim() === "1";
    if (pinned) {
      const tallest = Math.max(...chapters.map((c) => c.scrollHeight));
      if (tallest > rail.clientHeight) {
        section.dataset.stacked = "";
        pinned = false;
      }
    }
    if (!pinned) {
      cancelAnimationFrame(frame);
      frame = 0;
      rail.style.transform = "";
      return;
    }
    let thread = "M-20 24";
    for (let x = -20; x < window.innerWidth + 40; x += 120) {
      thread += "q30 -15 60 0t60 0";
    }
    guide.setAttribute("d", thread);
    sewn.setAttribute("d", thread);
    threadLength = guide.getTotalLength();
  };

  const track = () => {
    held = null;
    place = null;
    if (window.scrollY < 2) return;
    const y = window.innerHeight * 0.45;
    const eye = document.elementFromPoint(window.innerWidth / 2, y);
    if (!eye) return;
    const around: Place["around"] = [];
    for (
      let element: Element | null = eye;
      element && element !== document.body;
      element = element.parentElement
    ) {
      const { top, height } = element.getBoundingClientRect();
      around.push({ element, share: height ? (y - top) / height : 0 });
    }
    const box = section.getBoundingClientRect();
    const entering = box.top >= BAR + 1;
    const leaving = box.bottom <= window.innerHeight - 1;
    const pinnedHere = pinned && section.contains(eye);
    place = {
      progress: pinned && !entering && !leaving ? target : null,
      edge:
        pinnedHere && entering
          ? { side: "top", y: box.top }
          : pinnedHere && leaving
            ? { side: "bottom", y: box.bottom - window.innerHeight }
            : null,
      around,
      y,
    };
  };

  const scrollToY = (top: number, behavior: ScrollBehavior) => {
    if (Math.abs(window.scrollY - top) > 0.5) {
      window.scrollTo({ top, behavior });
    }
  };

  const goTo = (progress: number, behavior: ScrollBehavior) => {
    const top = window.scrollY + section.getBoundingClientRect().top - BAR;
    scrollToY(top + progress * range(), behavior);
  };

  const putBack = ({ progress, edge, around, y }: Place) => {
    const box = section.getBoundingClientRect();
    if (pinned) {
      const chapter = chapters.findIndex((c) => c.contains(around[0].element));
      if (edge?.side === "top") {
        scrollToY(window.scrollY + box.top - edge.y, "instant");
        return;
      }
      if (edge) {
        const bottom = edge.y + window.innerHeight;
        scrollToY(window.scrollY + box.bottom - bottom, "instant");
        return;
      }
      if (progress !== null || chapter >= 0) {
        goTo(progress ?? STOPS[chapter], "instant");
        return;
      }
    }
    const kept = around.find(
      ({ element }) => element.getClientRects().length > 0,
    );
    if (!pinned && progress !== null) {
      const chapter = chapters[Math.round(travelled(progress))];
      if (!kept || !chapter.contains(kept.element)) {
        chapter.scrollIntoView({ behavior: "instant" });
        return;
      }
    }
    if (!kept) return;
    const { top, height } = kept.element.getBoundingClientRect();
    const eye = Math.min(y, window.innerHeight * 0.9);
    scrollToY(window.scrollY + top + height * kept.share - eye, "instant");
  };

  const settle = () => {
    const was = { place, pinned, size };
    size = windowSize();
    fit();
    /* a phone hiding its address bar changes the height of a stacked page and
       nothing in it, so there is nothing to put back. The same size again
       means the window went to another one and back between two frames. */
    const reflowed =
      pinned ||
      was.pinned ||
      was.size === size ||
      was.size.split("x")[0] !== size.split("x")[0];
    if (was.place && reflowed) putBack(was.place);
    if (pinned) jump();
    held = window.scrollY;
  };

  const onScroll = () => {
    /* the browser scrolls while a resize is under way; that isn't the reader */
    if (windowSize() !== size) return;
    if (pinned) {
      target = read();
      if (!frame && target !== shown) frame = requestAnimationFrame(glide);
    }
    if (held !== null && Math.abs(window.scrollY - held) < 2) return;
    track();
  };

  /** Follows a link to a chapter, which the browser can't do while they're pinned side by side. */
  const land = () => {
    if (!window.location.hash || chapterVisited()) return;
    const id = window.location.hash.slice(1);
    const index = chapters.findIndex((chapter) => chapter.id === id);
    if (index < 0) return;
    markVisited();
    if (!pinned) return;
    goTo(STOPS[index], "instant");
    jump();
    track();
  };

  let focusFrame = 0;
  const onFocus = (event: FocusEvent) => {
    cancelAnimationFrame(focusFrame);
    const element = event.target as Element;
    if (!pinned || !element.matches(":focus-visible")) return;
    const index = chapters.findIndex((c) => c.contains(element));
    if (index >= 0 && index !== Math.round(travelled(target))) {
      /* Safari scrolls to what was focused after this event, which would stop the glide */
      focusFrame = requestAnimationFrame(() => {
        if (pinned) goTo(STOPS[index], "smooth");
      });
    }
  };

  /* text can change size when the fonts arrive. Only a change of layout moves
     anything, and then the reader goes with it. */
  let stopped = false;
  document.fonts.ready.then(() => {
    if (stopped) return;
    const wasPinned = pinned;
    const wasPlace = place;
    fit();
    if (pinned === wasPinned) return;
    if (wasPlace) putBack(wasPlace);
    if (pinned) jump();
    held = window.scrollY;
  });

  fit();
  if (pinned) jump();
  land();
  track();

  window.addEventListener("resize", settle);
  window.addEventListener("scroll", onScroll, { passive: true });
  window.addEventListener("hashchange", land);
  rail.addEventListener("focusin", onFocus);
  const stopMotion = subscribeMotion(settle);

  return {
    goToChapter(index: number) {
      if (!pinned) return false;
      goTo(STOPS[index], "smooth");
      return true;
    },
    stop() {
      stopped = true;
      cancelAnimationFrame(frame);
      window.removeEventListener("resize", settle);
      window.removeEventListener("scroll", onScroll);
      window.removeEventListener("hashchange", land);
      rail.removeEventListener("focusin", onFocus);
      cancelAnimationFrame(focusFrame);
      stopMotion();
    },
  };
}

/**
 * Three chapters on one long cloth. On a large window, scrolling down travels
 * sideways while a needle sews the way; everywhere else they're a stack.
 */
export function Journey({
  label,
  navLabel,
  chapters,
  children,
}: {
  label: string;
  navLabel: string;
  chapters: readonly Pick<ChapterContent, "id" | "tab">[];
  /** One <Chapter> for each entry in `chapters`. */
  children: ReactNode;
}) {
  const steel = useId();
  const section = useRef<HTMLElement>(null);
  const rail = useRef<HTMLDivElement>(null);
  const seam = useRef<HTMLElement>(null);
  const guide = useRef<SVGPathElement>(null);
  const sewn = useRef<SVGPathElement>(null);
  const needle = useRef<SVGGElement>(null);
  const cloth = useRef<ClothHandle>(null);
  const journey = useRef<ReturnType<typeof startJourney> | null>(null);

  useEffect(() => {
    if (
      !section.current ||
      !rail.current ||
      !seam.current ||
      !guide.current ||
      !sewn.current ||
      !needle.current
    ) {
      return;
    }
    const started = startJourney({
      section: section.current,
      rail: rail.current,
      seam: seam.current,
      guide: guide.current,
      sewn: sewn.current,
      needle: needle.current,
      cloth: cloth.current,
    });
    journey.current = started;
    return () => {
      journey.current = null;
      started.stop();
    };
  }, []);

  const follow = (event: MouseEvent, index: number, id: string) => {
    if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey)
      return;
    if (!journey.current?.goToChapter(index)) return;
    event.preventDefault();
    markVisited(`#${id}`);
  };

  return (
    <section className="journey" aria-label={label} ref={section}>
      <div className="journey-pin">
        <Cloth scene="journey" className="journey-cloth" ref={cloth} />
        <div className="journey-rail" ref={rail}>
          {children}
        </div>
        <nav className="seam" aria-label={navLabel} ref={seam}>
          <svg aria-hidden="true">
            <linearGradient id={steel} x1="0" y1="0" x2="0" y2="1">
              <stop stopColor="#fff" />
              <stop offset=".55" stopColor="#d8d4ca" />
              <stop offset="1" stopColor="#8f8b83" />
            </linearGradient>
            <path className="thread-guide" ref={guide} />
            <path className="thread-sewn" ref={sewn} />
            <g className="needle" ref={needle} style={{ visibility: "hidden" }}>
              <path
                d="M0 0C3-5.4 14-5.6 30-4.4L112 0L30 4.4C14 5.6 3 5.4 0 0Z"
                fill={`url(#${steel})`}
              />
              <path
                d="M9 0H25"
                stroke="#1d1d1d"
                strokeWidth="3"
                strokeLinecap="round"
              />
              <path
                d="M-3 0C5-4 9-3 15 0"
                stroke="#fff3d6"
                strokeWidth="3"
                fill="none"
                strokeLinecap="round"
              />
            </g>
          </svg>
          {chapters.map(({ id, tab }, index) => (
            <a
              key={id}
              href={`#${id}`}
              onClick={(event) => follow(event, index, id)}
            >
              {tab}
            </a>
          ))}
        </nav>
      </div>
    </section>
  );
}
