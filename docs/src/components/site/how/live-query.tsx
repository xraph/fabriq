"use client";

import { Radio, Ticket } from "lucide-react";
import {
  type CSSProperties,
  useEffect,
  useLayoutEffect,
  useReducer,
  useRef,
} from "react";
import type { liveQuery } from "@/content/how-it-works";
import { WindowHead } from "../blocks";
import { Button } from "../controls";
import { prefersReducedMotion, usePlaying } from "../motion";
import { fill, Rich } from "../rich";

type Copy = typeof liveQuery;
type Row = {
  id: string;
  title: string;
  customer: string;
  /** Lower is more urgent. */
  rank: number;
  open: boolean;
};
type Note = { key: number; text: string; color: string };
type State = {
  rows: Row[];
  notes: Note[];
  nextId: number;
  nextKey: number;
  /** The visitor has taken over, so the demo stops playing by itself. */
  byHand: boolean;
};
type Action = ({ type: "solve"; id: string } | { type: "add" | "rename" }) & {
  auto?: boolean;
};

const NOTES_SHOWN = 4;
const EASE = "cubic-bezier(.2,.7,.2,1)";
const COLORS = {
  snapshot: "var(--mute)",
  enter: "var(--ok)",
  leave: "var(--red)",
  update: "var(--gold)",
};

const inView = (rows: Row[], shown: number) =>
  rows
    .filter((row) => row.open)
    .sort((a, b) => a.rank - b.rank)
    .slice(0, shown);

function begin(copy: Copy): State {
  return {
    rows: copy.tickets.map((ticket, rank) => ({ ...ticket, rank, open: true })),
    notes: [{ key: 0, text: copy.deltas.snapshot, color: COLORS.snapshot }],
    nextId: copy.nextId,
    nextKey: 1,
    byHand: false,
  };
}

function withNotes(
  state: State,
  added: { delta: keyof typeof COLORS; text: string }[],
): State {
  const notes = added.map(({ delta, text }, index) => ({
    key: state.nextKey + index,
    text,
    color: COLORS[delta],
  }));
  return {
    ...state,
    nextKey: state.nextKey + notes.length,
    notes: [...notes.reverse(), ...state.notes].slice(0, NOTES_SHOWN),
  };
}

/** Changes the rows, and tells the screen what came into view and what left. */
function change(state: State, copy: Copy, rows: Row[]): State {
  const before = inView(state.rows, copy.shown).map(({ id }) => id);
  const after = inView(rows, copy.shown).map(({ id }) => id);
  return withNotes({ ...state, rows }, [
    ...before
      .filter((id) => !after.includes(id))
      .map((id) => ({
        delta: "leave" as const,
        text: fill(copy.deltas.leave, { id }),
      })),
    ...after
      .filter((id) => !before.includes(id))
      .map((id) => ({
        delta: "enter" as const,
        text: fill(copy.deltas.enter, { id, place: after.indexOf(id) + 1 }),
      })),
  ]);
}

/* when the list is about to run short, solved tickets come back at the end of
   it, out of sight */
function refill(rows: Row[], shown: number): Row[] {
  if (rows.filter((row) => row.open).length > shown) return rows;
  const last = Math.max(...rows.map((row) => row.rank));
  return rows.map((row, index) =>
    row.open ? row : { ...row, open: true, rank: last + 1 + index },
  );
}

function reduce(copy: Copy, before: State, action: Action): State {
  const state = { ...before, byHand: before.byHand || !action.auto };
  const { rows, nextId } = state;
  switch (action.type) {
    case "solve": {
      const solved = change(
        state,
        copy,
        rows.map((row) =>
          row.id === action.id ? { ...row, open: false } : row,
        ),
      );
      return { ...solved, rows: refill(solved.rows, copy.shown) };
    }
    case "add": {
      const ticket = copy.newTickets[nextId % copy.newTickets.length];
      const first = Math.min(
        ...rows.filter((row) => row.open).map((row) => row.rank),
      );
      return {
        ...change(state, copy, [
          ...rows,
          { ...ticket, id: String(nextId), rank: first - 1, open: true },
        ]),
        nextId: nextId + 1,
      };
    }
    case "rename": {
      const { id, title } = inView(rows, copy.shown)[1];
      const renamed = title.endsWith(copy.renamed)
        ? title.slice(0, -copy.renamed.length)
        : title + copy.renamed;
      return withNotes(
        {
          ...state,
          rows: rows.map((row) =>
            row.id === id ? { ...row, title: renamed } : row,
          ),
        },
        [{ delta: "update", text: fill(copy.deltas.update, { id }) }],
      );
    }
  }
}

/** The four most urgent tickets, kept current while rows come and go. */
export function LiveQueryDemo({ copy }: { copy: Copy }) {
  const [state, dispatch] = useReducer(
    (before: State, action: Action) => reduce(copy, before, action),
    copy,
    begin,
  );
  const { rows, notes, byHand } = state;
  const shown = inView(rows, copy.shown);
  const order = shown.map(({ id }) => id).join();
  const playing = usePlaying();
  const list = useRef<HTMLFieldSetElement>(null);
  const tops = useRef<Map<string, number> | null>(null);
  /** The place in the list whose button has focus and is about to go. */
  const focused = useRef(-1);

  const latest = useRef(shown);
  useLayoutEffect(() => {
    latest.current = shown;
  });

  // biome-ignore lint/correctness/useExhaustiveDependencies: runs when the rows in view change
  useLayoutEffect(() => {
    const items = [...(list.current?.children ?? [])] as HTMLElement[];
    /* solving a ticket takes its button away, so focus moves to the next one */
    if (focused.current >= 0) {
      items[Math.min(focused.current, items.length - 1)]
        ?.querySelector("button")
        ?.focus({ preventScroll: true });
      focused.current = -1;
    }
    const before = tops.current;
    const now = new Map(
      items.map((item) => [item.dataset.id ?? "", item.offsetTop]),
    );
    tops.current = now;
    if (!before || prefersReducedMotion()) return;
    for (const item of items) {
      const was = before.get(item.dataset.id ?? "");
      if (was === undefined) {
        item.animate(
          [
            {
              opacity: 0,
              transform: "translateY(14px)",
              background: "#efb86626",
            },
            { opacity: 1, transform: "none" },
          ],
          { duration: 520, easing: EASE },
        );
      } else if (was !== item.offsetTop) {
        item.animate(
          [
            { transform: `translateY(${was - item.offsetTop}px)` },
            { transform: "none" },
          ],
          { duration: 420, easing: EASE },
        );
      }
    }
  }, [order]);

  useEffect(() => {
    if (!playing || byHand) return;
    let step = 0;
    const timer = setInterval(() => {
      if (document.hidden || window.scrollY > window.innerHeight) return;
      /* leave the list alone while someone is moving through it by keyboard */
      if (list.current?.contains(document.activeElement)) return;
      const turn = step++;
      if (turn % 3 === 2) dispatch({ type: "add", auto: true });
      else {
        dispatch({
          type: "solve",
          id: latest.current[turn % 2 ? 1 : 0].id,
          auto: true,
        });
      }
    }, 4200);
    return () => clearInterval(timer);
  }, [playing, byHand]);

  return (
    <>
      <WindowHead title={copy.title} aside={copy.aside} />
      <fieldset className="live-rows" aria-label={copy.label} ref={list}>
        {shown.map((row, index) => (
          <div className="live-row" key={row.id} data-id={row.id}>
            <span>
              {row.title}
              <small>{fill(copy.row, row)}</small>
            </span>
            <Button
              aria-label={fill(copy.solveLabel, row)}
              onClick={(event) => {
                if (event.currentTarget === document.activeElement) {
                  focused.current = index;
                }
                dispatch({ type: "solve", id: row.id });
              }}
            >
              {copy.solve}
            </Button>
          </div>
        ))}
      </fieldset>
      <div className="button-row">
        <Button icon={Ticket} onClick={() => dispatch({ type: "add" })}>
          {copy.add}
        </Button>
        <Button icon={Radio} onClick={() => dispatch({ type: "rename" })}>
          {copy.rename}
        </Button>
      </div>
      <div className="activity activity-ruled">
        <h2>{copy.sent}</h2>
        {/* quiet while the demo plays by itself, so it doesn't talk over a screen reader */}
        <ul aria-live={byHand ? "polite" : "off"}>
          {notes.map((note) => (
            <li key={note.key} style={{ "--c": note.color } as CSSProperties}>
              <span>
                <Rich>{note.text}</Rich>
              </span>
            </li>
          ))}
        </ul>
      </div>
    </>
  );
}
