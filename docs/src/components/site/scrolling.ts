/* The browser and the router put the reader back on Back and reload, with two
   gaps: an address with a #section can go to the section again, and pressing
   Back while the page is gliding to one lets the glide finish. So the site also
   keeps the place in the history entry and puts the reader back there. */

type Place = { y: number; width: number };
type EntryState = { sitePlace?: Place } | null;

/** How long the browser may still move the page after it has loaded. */
const SETTLE = 400;
const TAKES_OVER = ["wheel", "touchmove", "keydown", "pointerdown"] as const;

function savePlace() {
  const sitePlace: Place = {
    y: Math.round(window.scrollY),
    width: window.innerWidth,
  };
  /* Next.js keeps its own state in here, so add to it */
  window.history.replaceState({ ...window.history.state, sitePlace }, "");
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
  let timer: ReturnType<typeof setTimeout> | undefined;
  let frame = 0;

  const stopRestoring = () => {
    cancelAnimationFrame(frame);
    frame = 0;
  };

  const save = () => {
    clearTimeout(timer);
    if (!frame) savePlace();
  };
  const saveSoon = () => {
    clearTimeout(timer);
    timer = setTimeout(save, 150);
  };

  const restore = () => {
    clearTimeout(timer);
    stopRestoring();
    const place = (window.history.state as EntryState)?.sitePlace;
    if (!place || place.width !== window.innerWidth) return;
    let settled = 0;
    const hold = (now: number) => {
      if (Math.abs(window.scrollY - place.y) > 1) {
        window.scrollTo({ top: place.y, behavior: "instant" });
      }
      if (document.readyState === "complete") settled ||= now;
      frame =
        settled && now - settled > SETTLE ? 0 : requestAnimationFrame(hold);
    };
    hold(performance.now());
  };

  const onClick = (event: MouseEvent) => {
    /* the entry being left won't be current by the time the page has moved */
    save();
    glideToSection(event);
  };

  let path = window.location.pathname;
  const onPop = () => {
    /* another page puts itself back once it is drawn */
    if (window.location.pathname === path) restore();
  };

  window.addEventListener("scroll", saveSoon, { passive: true });
  window.addEventListener("pagehide", save);
  window.addEventListener("popstate", onPop);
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
      clearTimeout(timer);
      stopRestoring();
      window.removeEventListener("scroll", saveSoon);
      window.removeEventListener("pagehide", save);
      window.removeEventListener("popstate", onPop);
      document.removeEventListener("click", onClick, { capture: true });
      for (const type of TAKES_OVER) {
        window.removeEventListener(type, stopRestoring);
      }
      delete document.documentElement.dataset.gliding;
    },
  };
}
