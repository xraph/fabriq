"use client";

import {
  createContext,
  type HTMLAttributes,
  type ReactNode,
  type Ref,
  use,
  useEffect,
  useImperativeHandle,
  useRef,
} from "react";
import { cn } from "@/lib/cn";
import { addPicture, type PictureHandle } from "./engine";
import { type Palette, SCENES, type Scene, sceneView } from "./scenes";

const PaletteContext = createContext<Palette | null>(null);

/** Dyes every cloth inside it. */
export function ClothPalette({
  palette,
  children,
}: {
  palette: Palette;
  children: ReactNode;
}) {
  return <PaletteContext value={palette}>{children}</PaletteContext>;
}

export type ClothHandle = Pick<PictureHandle, "update" | "redraw">;

type ClothProps = HTMLAttributes<HTMLDivElement> & {
  scene: Scene;
  /** Let a saved ticket run along the threads. */
  carriesPulse?: boolean;
  ref?: Ref<ClothHandle>;
};

/** A picture of woven cloth, with its children on top. */
export function Cloth({
  scene,
  carriesPulse = false,
  ref,
  className,
  children,
  ...props
}: ClothProps) {
  const palette = use(PaletteContext);
  if (!palette) throw new Error("<Cloth> needs a <ClothPalette> around it");

  const box = useRef<HTMLDivElement>(null);
  const back = useRef<HTMLCanvasElement>(null);
  const front = useRef<HTMLCanvasElement>(null);
  const picture = useRef<PictureHandle | null>(null);

  useImperativeHandle(
    ref,
    () => ({
      update: (change) => picture.current?.update(change),
      redraw: () => picture.current?.redraw(),
    }),
    [],
  );

  useEffect(() => {
    if (!box.current || !back.current) return;
    const added = addPicture({
      box: box.current,
      back: back.current,
      front: front.current,
      view: sceneView(scene, palette),
      carriesPulse,
    });
    picture.current = added;
    return () => {
      picture.current = null;
      added.remove();
    };
  }, [scene, palette, carriesPulse]);

  return (
    <div ref={box} className={cn("cloth", className)} {...props}>
      {/* biome-ignore lint/a11y/noAriaHiddenOnFocusable: a canvas can't take focus without a tabindex */}
      <canvas ref={back} aria-hidden="true" />
      {"fold" in SCENES[scene] && (
        // biome-ignore lint/a11y/noAriaHiddenOnFocusable: a canvas can't take focus without a tabindex
        <canvas ref={front} aria-hidden="true" />
      )}
      {children}
    </div>
  );
}
