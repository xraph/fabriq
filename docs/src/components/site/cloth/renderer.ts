import type { View } from "./scenes";
import { fragmentShader, vertexShader } from "./shaders";

const COLUMNS = 460;
const ROWS = 250;
/* the mesh runs from the camera's feet to the horizon */
const NEAR_EDGE = 4.2;
const DEPTH = 44.2;

const UNIFORMS = ["T", "S", "M", "W", "C", "L", "A", "U", "K"] as const;

export type DrawOptions = {
  time: number;
  /** How far a write has run along the weft, or 0 for none. */
  pulse: number;
  /** Draw only the cloth in front of this depth, on a clear background. */
  fold?: number;
};

export type Renderer = {
  draw: (target: HTMLCanvasElement, view: View, options: DrawOptions) => void;
  dispose: () => void;
};

function compile(gl: WebGL2RenderingContext, type: number, source: string) {
  const shader = gl.createShader(type);
  if (!shader) throw new Error("could not create a shader");
  gl.shaderSource(shader, source);
  gl.compileShader(shader);
  if (!gl.getShaderParameter(shader, gl.COMPILE_STATUS)) {
    throw new Error(gl.getShaderInfoLog(shader) ?? "shader did not compile");
  }
  return shader;
}

function link(gl: WebGL2RenderingContext) {
  const program = gl.createProgram();
  gl.attachShader(program, compile(gl, gl.VERTEX_SHADER, vertexShader));
  gl.attachShader(program, compile(gl, gl.FRAGMENT_SHADER, fragmentShader));
  gl.linkProgram(program);
  if (!gl.getProgramParameter(program, gl.LINK_STATUS)) {
    throw new Error(gl.getProgramInfoLog(program) ?? "program did not link");
  }
  return program;
}

function uploadMesh(gl: WebGL2RenderingContext, program: WebGLProgram) {
  const points = new Float32Array((COLUMNS + 1) * (ROWS + 1) * 2);
  let at = 0;
  for (let y = 0; y <= ROWS; y++) {
    for (let x = 0; x <= COLUMNS; x++) {
      points[at++] = x / COLUMNS;
      points[at++] = y / ROWS;
    }
  }
  const triangles = new Uint32Array(COLUMNS * ROWS * 6);
  at = 0;
  for (let y = 0; y < ROWS; y++) {
    for (let x = 0; x < COLUMNS; x++) {
      const a = y * (COLUMNS + 1) + x;
      const b = a + COLUMNS + 1;
      triangles.set([a, a + 1, b, b, a + 1, b + 1], at);
      at += 6;
    }
  }
  gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
  gl.bufferData(gl.ARRAY_BUFFER, points, gl.STATIC_DRAW);
  gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, gl.createBuffer());
  gl.bufferData(gl.ELEMENT_ARRAY_BUFFER, triangles, gl.STATIC_DRAW);
  const position = gl.getAttribLocation(program, "a");
  gl.enableVertexAttribArray(position);
  gl.vertexAttribPointer(position, 2, gl.FLOAT, false, 0, 0);
}

const rgb = (hex: string) =>
  [1, 3, 5].map((at) => Number.parseInt(hex.slice(at, at + 2), 16) / 255);

/**
 * One hidden WebGL canvas draws every picture on the page, and each picture
 * gets a copy on its own 2D canvas. Returns null where WebGL 2 is missing, and
 * the still image behind each canvas shows instead.
 */
export function createRenderer(): Renderer | null {
  const source = document.createElement("canvas");
  const gl = source.getContext("webgl2", {
    antialias: true,
    preserveDrawingBuffer: true,
  });
  if (!gl) return null;

  const release = () => gl.getExtension("WEBGL_lose_context")?.loseContext();

  let program: WebGLProgram;
  try {
    program = link(gl);
  } catch (error) {
    console.warn("The cloth could not be drawn.", error);
    release();
    return null;
  }
  // biome-ignore lint/correctness/useHookAtTopLevel: a WebGL call, not a hook
  gl.useProgram(program);
  uploadMesh(gl, program);
  gl.enable(gl.DEPTH_TEST);
  gl.enable(gl.SCISSOR_TEST);
  const uniform = Object.fromEntries(
    UNIFORMS.map((name) => [name, gl.getUniformLocation(program, name)]),
  ) as Record<(typeof UNIFORMS)[number], WebGLUniformLocation | null>;

  return {
    draw(target, view, { time, pulse, fold }) {
      const { width, height } = target;
      const context = target.getContext("2d");
      if (!width || !height || !context || gl.isContextLost()) return;
      if (source.width < width) source.width = width;
      if (source.height < height) source.height = height;

      gl.viewport(0, 0, width, height);
      gl.scissor(0, 0, width, height);
      gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
      gl.uniform1f(uniform.T, time);
      gl.uniform1f(uniform.S, 0);
      gl.uniform1f(uniform.M, view.height ?? 1);
      gl.uniform1f(uniform.W, view.spread ?? 1);
      gl.uniform4f(uniform.C, ...view.from, 0);
      gl.uniform4f(uniform.L, ...view.to, view.zoom);
      gl.uniform1f(uniform.A, width / height);
      gl.uniform1f(uniform.U, pulse);
      gl.uniform3fv(
        uniform.K,
        [...view.cloths, view.sky.horizon, view.sky.top].flatMap(rgb),
      );
      const rows =
        fold === undefined
          ? ROWS
          : Math.round(ROWS * ((NEAR_EDGE - fold) / DEPTH) ** (1 / 1.6));
      gl.drawElements(gl.TRIANGLES, rows * COLUMNS * 6, gl.UNSIGNED_INT, 0);

      if (fold === undefined) {
        const sky = context.createLinearGradient(0, 0, 0, height);
        sky.addColorStop(0, view.sky.top);
        sky.addColorStop(view.horizon * 0.62, view.sky.middle);
        sky.addColorStop(view.horizon, view.sky.horizon);
        context.fillStyle = sky;
        context.fillRect(0, 0, width, height);
      } else {
        context.clearRect(0, 0, width, height);
      }
      context.drawImage(
        source,
        0,
        source.height - height,
        width,
        height,
        0,
        0,
        width,
        height,
      );
    },
    dispose: release,
  };
}
