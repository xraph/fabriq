"use client";

import { useEffect, useRef } from "react";
import { prefersReducedMotion, subscribeMotion } from "../motion";

/** How far down the window the needle keeps its place. */
const EYE = 0.6;
const STITCH = 140;

/**
 * A thread down the side of its parent, sewn as far as the reader has got. The
 * parent says where it hangs with `--x`, in pixels or as a percentage.
 */
export function StitchedThread() {
  const drawing = useRef<SVGSVGElement>(null);
  const guide = useRef<SVGPathElement>(null);
  const sewn = useRef<SVGPathElement>(null);
  const needle = useRef<SVGGElement>(null);

  useEffect(() => {
    const parent = drawing.current?.parentElement;
    if (!parent || !guide.current || !sewn.current || !needle.current) return;
    const [path, done, tip] = [guide.current, sewn.current, needle.current];
    let height = 0;
    let length = 0;

    const move = () => {
      if (!height) return;
      const still = prefersReducedMotion();
      const reader =
        window.innerHeight * EYE - parent.getBoundingClientRect().top;
      const y = still ? height : Math.min(height, Math.max(0, reader));
      done.style.clipPath = `inset(-9px -40px ${Math.max(0, height - y)}px -40px)`;
      tip.style.display = still ? "none" : "";
      if (still) return;

      let low = 0;
      let high = length;
      for (let i = 0; i < 16; i++) {
        const middle = (low + high) / 2;
        if (path.getPointAtLength(middle).y < y) low = middle;
        else high = middle;
      }
      const at = path.getPointAtLength(low);
      const ahead = path.getPointAtLength(Math.min(length, low + 3));
      const angle =
        ahead.y > at.y
          ? (Math.atan2(ahead.y - at.y, ahead.x - at.x) * 180) / Math.PI
          : 90;
      tip.setAttribute(
        "transform",
        `translate(${at.x},${at.y}) rotate(${angle})`,
      );
    };

    const hang = () => {
      height = parent.clientHeight;
      /* the page is being taken away, so there is nothing to measure */
      if (!height) return;
      const place = getComputedStyle(parent).getPropertyValue("--x").trim();
      const x = place.endsWith("%")
        ? (parent.clientWidth * Number.parseFloat(place)) / 100
        : Number.parseFloat(place);
      const sway = window.innerWidth > 760 ? 20 : 7;
      let thread = `M${x} 0`;
      for (let y = 0; y < height - 20; y += STITCH) {
        thread += `q${sway} 35 0 70t0 70`;
      }
      path.setAttribute("d", thread);
      done.setAttribute("d", thread);
      length = path.getTotalLength();
      move();
    };

    hang();
    const watch = new ResizeObserver(hang);
    watch.observe(parent);
    window.addEventListener("scroll", move, { passive: true });
    const stopMotion = subscribeMotion(move);
    return () => {
      watch.disconnect();
      window.removeEventListener("scroll", move);
      stopMotion();
    };
  }, []);

  return (
    <svg aria-hidden="true" ref={drawing}>
      <path className="thread-guide" ref={guide} />
      <path className="thread-sewn" ref={sewn} />
      <g className="needle" ref={needle} style={{ display: "none" }}>
        <path
          d="M0 0C3-5.4 14-5.6 30-4.4L92 0L30 4.4C14 5.6 3 5.4 0 0Z"
          fill="#e4e0d6"
        />
        <path
          d="M9 0H25"
          stroke="#1d1d1d"
          strokeWidth="3"
          strokeLinecap="round"
        />
      </g>
    </svg>
  );
}
