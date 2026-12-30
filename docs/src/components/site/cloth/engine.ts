import { isPlaying, subscribeMotion } from "../motion";
import { createRenderer, type Renderer } from "./renderer";
import type { View } from "./scenes";

/* One frame loop for every picture on the page. It starts with the first
   picture, stops with the last, and only draws the ones on screen. */

const FRAME = 30;
const SLOW_FRAME = 58;

type Picture = {
  box: HTMLElement;
  back: HTMLCanvasElement;
  /** The fold that covers the bottom of the window, on pictures that have one. */
  front: HTMLCanvasElement | null;
  view: View;
  /** Whether a saved ticket runs along this picture's threads. */
  carriesPulse: boolean;
  visible: boolean;
};

export type PictureHandle = {
  update: (change: Partial<View>) => void;
  redraw: () => void;
  remove: () => void;
};

const pictures = new Map<Element, Picture>();
let renderer: Renderer | null | undefined;
let sees: IntersectionObserver | null = null;
let sizes: ResizeObserver | null = null;
let stopMotion: (() => void) | null = null;
let frame = 0;
let last = 0;
let clock = 3;
let pulse = 0;
/* drops when the machine can't keep up */
let resolution = 1;
let slowFrames = 0;

function draw(picture: Picture) {
  const { back, front, view } = picture;
  const run = picture.carriesPulse ? pulse : 0;
  renderer?.draw(back, view, { time: clock, pulse: run });
  if (front) {
    renderer?.draw(front, view, { time: clock, pulse: run, fold: view.fold });
  }
}

function fit(picture: Picture) {
  const { box, back, front } = picture;
  const width = box.clientWidth;
  const height = box.clientHeight;
  if (!width || !height) return;
  const scale =
    Math.min(window.devicePixelRatio || 1, 1.5, 1500 / width) * resolution;
  for (const canvas of [back, front]) {
    if (!canvas) continue;
    canvas.width = Math.round(width * scale);
    canvas.height = Math.round(height * scale);
  }
  if (picture.visible) draw(picture);
}

const onScreen = () => [...pictures.values()].filter((p) => p.visible);

function tick(now: number) {
  frame = requestAnimationFrame(tick);
  const passed = now - last;
  if (passed < FRAME) return;
  last = now;
  /* a long gap means the tab was hidden, so don't jump ahead */
  if (passed > 400) return;

  clock += Math.min(passed, 60) / 1000;
  if (pulse > 0) {
    pulse += passed / 2600;
    if (pulse > 1.4) pulse = 0;
  }
  for (const picture of onScreen()) draw(picture);

  slowFrames =
    passed > SLOW_FRAME ? slowFrames + 1 : Math.max(0, slowFrames - 1);
  if (slowFrames > 24 && resolution > 0.45) {
    slowFrames = 0;
    resolution *= 0.75;
    for (const picture of pictures.values()) fit(picture);
  }
}

/* the loop only runs while something on screen is allowed to move */
function schedule() {
  const run = Boolean(renderer) && isPlaying() && onScreen().length > 0;
  if (run && !frame) frame = requestAnimationFrame(tick);
  if (!run && frame) {
    cancelAnimationFrame(frame);
    frame = 0;
  }
}

function start() {
  renderer = createRenderer();
  sees = new IntersectionObserver(
    (entries) => {
      for (const entry of entries) {
        const picture = pictures.get(entry.target);
        if (!picture) continue;
        picture.visible = entry.isIntersecting;
        if (picture.visible) draw(picture);
      }
      schedule();
    },
    { rootMargin: "80px" },
  );
  sizes = new ResizeObserver((entries) => {
    for (const entry of entries) {
      const picture = pictures.get(entry.target);
      if (picture) fit(picture);
    }
  });
  stopMotion = subscribeMotion(schedule);
}

function stop() {
  cancelAnimationFrame(frame);
  frame = 0;
  pulse = 0;
  sees?.disconnect();
  sizes?.disconnect();
  stopMotion?.();
  renderer?.dispose();
  sees = sizes = stopMotion = null;
  renderer = undefined;
}

export function addPicture(picture: Omit<Picture, "visible">): PictureHandle {
  if (renderer === undefined) start();
  const added: Picture = { ...picture, visible: false };
  pictures.set(picture.box, added);
  sizes?.observe(picture.box);
  sees?.observe(picture.box);

  return {
    update(change) {
      added.view = { ...added.view, ...change };
    },
    redraw() {
      if (added.visible) draw(added);
    },
    remove() {
      pictures.delete(picture.box);
      sees?.unobserve(picture.box);
      sizes?.unobserve(picture.box);
      /* moving between two pages of the site removes one set of pictures and
         adds the next in the same commit, so wait before giving up the context */
      setTimeout(() => {
        if (pictures.size === 0 && renderer !== undefined) stop();
        else schedule();
      });
    },
  };
}

/** Sends a write along the threads of the pictures that carry it. */
export function sendPulse() {
  pulse = 0.01;
}
