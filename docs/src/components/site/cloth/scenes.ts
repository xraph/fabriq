type Hex = `#${string}`;
type Vec3 = readonly [number, number, number];

/* natural dyes, each from shade to sunlight */
const DYES = {
  madder: ["#2c0b12", "#a83a28", "#e2774a", "#f0cfa6"],
  indigo: ["#0a1230", "#2a3f80", "#6d86c4", "#d8dcea"],
  ochre: ["#3a2008", "#bd8436", "#efc277", "#f4e6c6"],
  woad: ["#062026", "#1f6470", "#63a5ab", "#d3e6e2"],
  linen: ["#3b352b", "#b3a78f", "#ddd3bd", "#f7f1e2"],
  cochineal: ["#2b0718", "#8e2350", "#cf5f83", "#f0c9d0"],
  weld: ["#101d0c", "#4c6b34", "#9db267", "#e6ebc4"],
  walnut: ["#140d0a", "#4d372b", "#8f6f58", "#e1cdb6"],
} as const satisfies Record<string, readonly Hex[]>;

export type Dye = keyof typeof DYES;

/** The three cloths on a page, and the light behind its opening picture. */
export type Palette = {
  dyes: readonly [Dye, Dye, Dye];
  glow: { horizon: Hex; middle: Hex };
};

/** Sky colours, from the horizon up. */
export type Sky = { horizon: Hex; top: Hex; middle: Hex };

export type Camera = {
  from: Vec3;
  to: Vec3;
  zoom: number;
  /** Where the horizon sits, as a share of the picture's height. */
  horizon: number;
  /** How tall the hills are. */
  height?: number;
  /** How far the hills are stretched sideways. */
  spread?: number;
  /** Cloth nearer than this depth is drawn again in front of the page's window. */
  fold?: number;
  sky: "day" | "night";
};

const DAY: Sky = { horizon: "#ecc9a4", top: "#3d6f8f", middle: "#a4bfc0" };

export const SCENES = {
  home: {
    from: [0.6, 3.9, 5.6],
    to: [0.8, 2.3, -6],
    zoom: 1.5,
    horizon: 0.71,
    height: 1.8,
    spread: 0.55,
    fold: 0.7,
    sky: "night",
  },
  how: {
    from: [-7.5, 3.9, 5.6],
    to: [-6.2, 3.8, -6],
    zoom: 1.45,
    horizon: 0.72,
    height: 1.19,
    spread: 0.6,
    fold: 0.2,
    sky: "night",
  },
  postgres: {
    from: [5.4, 3.9, 5.4],
    to: [6.4, 4, -6],
    zoom: 1.4,
    horizon: 0.72,
    height: 1.12,
    spread: 0.6,
    fold: -0.5,
    sky: "night",
  },
  agents: {
    from: [-2.6, 3.9, 5.6],
    to: [-1.6, 4, -6],
    zoom: 1.5,
    horizon: 0.72,
    height: 1.26,
    spread: 0.55,
    fold: -0.5,
    sky: "night",
  },
  enterprise: {
    from: [9, 4, 5.4],
    to: [8.2, 5.7, -6],
    zoom: 1.35,
    horizon: 0.92,
    height: 1.19,
    spread: 0.6,
    fold: -0.5,
    sky: "night",
  },
  next: {
    from: [2.6, 4, 5.6],
    to: [0.6, 4.3, -6],
    zoom: 1.4,
    horizon: 0.72,
    height: 1.19,
    spread: 0.6,
    fold: -0.5,
    sky: "night",
  },
  compare: {
    from: [3.8, 3.9, 5.6],
    to: [3.2, 4.3, -6],
    zoom: 1.4,
    horizon: 0.72,
    height: 1.19,
    spread: 0.58,
    fold: -0.4,
    sky: "night",
  },
  journey: {
    from: [-7, 3.7, 5.2],
    to: [-6.6, 0.9, -6],
    zoom: 1.25,
    horizon: 0.36,
    height: 1.5,
    spread: 0.8,
    sky: "day",
  },
  closing: {
    from: [1, 4.2, 5],
    to: [1.6, 0.9, -8],
    zoom: 1.7,
    horizon: 0.24,
    sky: "day",
  },
  ridge: {
    from: [-3, 2.6, 2.6],
    to: [-5, 1.2, -6],
    zoom: 1.4,
    horizon: 0.36,
    sky: "day",
  },
  valley: {
    from: [4, 3.4, 1.5],
    to: [5.5, 1.2, -7],
    zoom: 1.4,
    horizon: 0.34,
    sky: "day",
  },
  bank: {
    from: [7, 3.4, 1.2],
    to: [10, 1.4, -6],
    zoom: 1.5,
    horizon: 0.3,
    sky: "day",
  },
  slope: {
    from: [-1.5, 3, 0.8],
    to: [-1.8, 1.4, -9],
    zoom: 1.5,
    horizon: 0.36,
    sky: "day",
  },
  crest: {
    from: [1.5, 2.8, 1],
    to: [7, 1.8, -9],
    zoom: 1.7,
    horizon: 0.2,
    sky: "day",
  },
  hollow: {
    from: [-6, 3, 2.4],
    to: [-6, 1, -6],
    zoom: 1.6,
    horizon: 0.3,
    sky: "day",
  },
} as const satisfies Record<string, Camera>;

export type Scene = keyof typeof SCENES;

/** Everything the renderer needs for one picture. */
export type View = Omit<Camera, "sky"> & {
  cloths: readonly Hex[];
  sky: Sky;
};

export function sceneView(scene: Scene, palette: Palette): View {
  const camera: Camera = SCENES[scene];
  return {
    ...camera,
    cloths: palette.dyes.flatMap((dye) => DYES[dye]),
    sky:
      camera.sky === "day"
        ? DAY
        : {
            horizon: palette.glow.horizon,
            top: "#1d1d1d",
            middle: palette.glow.middle,
          },
  };
}

function mix(a: Hex, b: Hex, amount: number): Hex {
  const channel = (hex: Hex, at: number) =>
    Number.parseInt(hex.slice(at, at + 2), 16);
  const mixed = [1, 3, 5].map((at) =>
    Math.round(channel(a, at) * (1 - amount) + channel(b, at) * amount)
      .toString(16)
      .padStart(2, "0"),
  );
  return `#${mixed.join("")}`;
}

export function mixSky(a: Sky, b: Sky, amount: number): Sky {
  return {
    horizon: mix(a.horizon, b.horizon, amount),
    top: mix(a.top, b.top, amount),
    middle: mix(a.middle, b.middle, amount),
  };
}

/** The journey runs from day, through noon, to dusk. */
export const JOURNEY_SKIES: readonly [Sky, Sky, Sky] = [
  DAY,
  { horizon: "#d9dfd6", top: "#3f7ba6", middle: "#9cc3d2" },
  { horizon: "#e9a878", top: "#28324f", middle: "#7a7f95" },
];
