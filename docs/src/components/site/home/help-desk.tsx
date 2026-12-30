"use client";

import {
  Bot,
  type LucideIcon,
  Play,
  Power,
  Radio,
  Receipt,
  Search,
  Ticket,
  Users,
  Waypoints,
} from "lucide-react";
import { type CSSProperties, useEffect, useReducer, useRef } from "react";
import type { desk } from "@/content/home";
import { cn } from "@/lib/cn";
import { Window, WindowHead } from "../blocks";
import { sendPulse } from "../cloth/engine";
import { Button, Icon, Segmented } from "../controls";
import { PostgresLogo } from "../logos";
import { prefersReducedMotion, usePlaying } from "../motion";
import { fill, Rich } from "../rich";

type Copy = typeof desk;
type TicketRow = Copy["tickets"][number] & {
  /** The version each copy holds, in the order of `copies`. */
  held: number[];
};
type Job = { key: number; ticket: number; copy: number; version: number };
type Note = { key: number; text: string; color: string };
type State = {
  tickets: TicketRow[];
  current: number;
  working: boolean;
  /** Changes saved in Postgres that the worker hasn't delivered. */
  queue: Job[];
  notes: Note[];
  /** The visitor has taken over, so the demo stops playing by itself. */
  byHand: boolean;
  nextKey: number;
};
type Action =
  | { type: "pick"; ticket: number }
  | { type: "save"; status: number }
  | { type: "advance"; ticket: number }
  | { type: "toggleWorker" }
  | { type: "deliver"; job: Job };

const MENU_ICONS: Record<string, LucideIcon> = {
  tickets: Ticket,
  customers: Users,
  invoices: Receipt,
};
const COPY_ICONS = [Search, Waypoints, Radio];
const NOTES_SHOWN = 4;
/* which tickets change while nobody has touched the demo */
const SCRIPT = [0, 2, 0, 1];

const GOLD = "var(--gold)";
const OK = "var(--ok)";
const RED = "var(--red)";

function begin(copy: Copy): State {
  const [first] = copy.tickets;
  const last = copy.tickets[copy.tickets.length - 1];
  const reached = copy.notes.reached;
  return {
    tickets: copy.tickets.map((ticket) => ({
      ...ticket,
      held: copy.copies.map(() => ticket.version),
    })),
    current: 0,
    working: true,
    queue: [],
    notes: [
      { key: 2, text: fill(reached, first), color: OK },
      { key: 1, text: fill(copy.notes.saved, first), color: GOLD },
      { key: 0, text: fill(reached, last), color: OK },
    ],
    byHand: false,
    nextKey: 3,
  };
}

function withNote(state: State, text: string, color: string): State {
  return {
    ...state,
    nextKey: state.nextKey + 1,
    notes: [{ key: state.nextKey, text, color }, ...state.notes].slice(
      0,
      NOTES_SHOWN,
    ),
  };
}

function save(state: State, copy: Copy, status: number): State {
  const index = state.current;
  const ticket = state.tickets[index];
  if (ticket.status === status) return state;
  const saved = { ...ticket, status, version: ticket.version + 1 };
  const jobs = copy.copies.map((_, at) => ({
    key: state.nextKey + 1 + at,
    ticket: index,
    copy: at,
    version: saved.version,
  }));
  return {
    ...withNote(state, fill(copy.notes.saved, saved), GOLD),
    tickets: state.tickets.with(index, saved),
    queue: [...state.queue, ...jobs],
    nextKey: state.nextKey + 1 + jobs.length,
  };
}

function reduce(copy: Copy, state: State, action: Action): State {
  switch (action.type) {
    case "pick":
      return { ...state, byHand: true, current: action.ticket };
    case "save":
      return save({ ...state, byHand: true }, copy, action.status);
    case "advance": {
      const { status } = state.tickets[action.ticket];
      return save(
        { ...state, current: action.ticket },
        copy,
        (status + 1) % copy.statuses.length,
      );
    }
    case "toggleWorker": {
      const working = !state.working;
      return withNote(
        { ...state, byHand: true, working },
        working ? copy.notes.started : copy.notes.stopped,
        working ? OK : RED,
      );
    }
    case "deliver": {
      const { job } = action;
      if (state.queue[0] !== job) return state;
      const ticket = state.tickets[job.ticket];
      const delivered = {
        ...state,
        queue: state.queue.slice(1),
        tickets: state.tickets.with(job.ticket, {
          ...ticket,
          held: ticket.held.with(job.copy, job.version),
        }),
      };
      return job.copy === copy.copies.length - 1
        ? withNote(
            delivered,
            fill(copy.notes.reached, { id: ticket.id, version: job.version }),
            OK,
          )
        : delivered;
    }
  }
}

function sayWhere({ queue, working, tickets, current }: State, copy: Copy) {
  const { says } = copy;
  if (working) {
    return queue.length
      ? fill(says.delivering, { version: tickets[current].version })
      : says.level;
  }
  if (!queue.length) return says.stopped;
  /* a change that is half delivered still counts as waiting */
  const count = Math.ceil(queue.length / copy.copies.length);
  return fill(count > 1 ? says.waitingMany : says.waitingOne, { count });
}

/** A support app and the copies of its data, kept in step by a worker you can stop. */
export function HelpDesk({ copy }: { copy: Copy }) {
  const [state, dispatch] = useReducer(
    (before: State, action: Action) => reduce(copy, before, action),
    copy,
    begin,
  );
  const { tickets, current, working, queue, notes, byHand } = state;
  const playing = usePlaying();
  const root = useRef<HTMLDivElement>(null);
  const bars = useRef<(HTMLElement | null)[]>([]);
  const ticket = tickets[current];

  /* the worker takes one change at a time from the front of the queue */
  const job = working ? queue[0] : undefined;
  const crowded = queue.length > 6;
  // biome-ignore lint/correctness/useExhaustiveDependencies: a delivery that has begun keeps its pace
  useEffect(() => {
    if (!job) return;
    const still = prefersReducedMotion();
    if (!still && job.ticket === current) {
      bars.current[job.copy]?.animate(
        [{ transform: "scaleX(0)" }, { transform: "none" }],
        { duration: 420, easing: "ease-out" },
      );
    }
    const timer = setTimeout(
      () => dispatch({ type: "deliver", job }),
      still ? 0 : crowded ? 170 : 440,
    );
    return () => clearTimeout(timer);
  }, [job]);

  useEffect(() => {
    if (!playing || byHand) return;
    let step = 0;
    const timer = setInterval(() => {
      if (document.hidden || window.scrollY > window.innerHeight * 1.3) return;
      /* leave the list alone while someone is moving through it by keyboard */
      if (root.current?.contains(document.activeElement)) return;
      dispatch({ type: "advance", ticket: SCRIPT[step++ % SCRIPT.length] });
      sendPulse();
    }, 4600);
    return () => clearInterval(timer);
  }, [playing, byHand]);

  const change = (status: number) => {
    if (status !== ticket.status) sendPulse();
    dispatch({ type: "save", status });
  };

  return (
    <div ref={root}>
      <Window className="desk">
        <div className="desk-side">
          <div className="account">
            <b>{copy.account.initial}</b>
            <span>
              {copy.account.name}
              <small>{copy.account.plan}</small>
            </span>
          </div>
          <ul>
            {copy.menu.map((item, index) => (
              <li key={item.label} className={cn(index === 0 && "current")}>
                <Icon of={MENU_ICONS[item.icon]} />
                {item.label}
                <em>{item.count}</em>
              </li>
            ))}
          </ul>
          <p>{copy.team.title}</p>
          <ul>
            {copy.team.viewing.map((person) => (
              <li key={person}>{person}</li>
            ))}
          </ul>
        </div>

        <div className="desk-main">
          <WindowHead title={copy.list.title} aside={copy.list.aside} />
          <fieldset className="ticket-list" aria-label={copy.list.title}>
            {tickets.map((row, index) => {
              const status = copy.statuses[row.status];
              const solved = row.status === copy.statuses.length - 1;
              return (
                <button
                  key={row.id}
                  type="button"
                  aria-pressed={index === current}
                  onClick={() => dispatch({ type: "pick", ticket: index })}
                >
                  <span>
                    {row.title}
                    <small>{row.customer}</small>
                  </span>
                  <span>
                    <span
                      className={cn("status", solved && "status-solid")}
                      style={{ "--c": status.color } as CSSProperties}
                    >
                      {status.label}
                    </span>
                  </span>
                  <em>{fill(copy.version, row)}</em>
                </button>
              );
            })}
          </fieldset>
          <div className="activity">
            <h3>{copy.activity}</h3>
            <ul>
              {notes.map((note) => (
                <li
                  key={note.key}
                  style={{ "--c": note.color } as CSSProperties}
                >
                  <span>
                    <Rich>{note.text}</Rich>
                  </span>
                </li>
              ))}
            </ul>
          </div>
        </div>

        <div className="desk-detail">
          <h2>
            <small>{fill(copy.heading, ticket)}</small>
            {ticket.title}
          </h2>
          <Segmented
            label={copy.statusLabel}
            options={copy.statuses.map(({ label }) => ({ id: label, label }))}
            isPressed={(index) => index === ticket.status}
            onPress={change}
          />
          <ul className="copies">
            <CopyLine
              icon={<PostgresLogo />}
              name={copy.sources[0]}
              holds={fill(copy.version, ticket)}
            />
            <CopyLine
              icon={<Icon of={Bot} />}
              name={copy.sources[1]}
              holds={fill(copy.version, ticket)}
            />
            {copy.copies.map((name, index) => {
              const version = ticket.held[index];
              const count = ticket.version - version;
              const behind = count > 0 && !working;
              return (
                <CopyLine
                  key={name}
                  icon={<Icon of={COPY_ICONS[index]} />}
                  name={name}
                  behind={behind}
                  holds={fill(behind ? copy.behind : copy.version, {
                    version,
                    count,
                  })}
                  bar={(element) => {
                    bars.current[index] = element;
                  }}
                />
              );
            })}
          </ul>
          {/* quiet while the demo plays by itself, so it doesn't talk over a screen reader */}
          <p role="status" aria-live={byHand ? "polite" : "off"}>
            {sayWhere(state, copy)}
          </p>
          <Button
            icon={working ? Power : Play}
            onClick={() => dispatch({ type: "toggleWorker" })}
          >
            {working ? copy.stop : copy.start}
          </Button>
        </div>
      </Window>
    </div>
  );
}

function CopyLine({
  icon,
  name,
  holds,
  behind = false,
  bar,
}: {
  icon: React.ReactNode;
  name: string;
  holds: string;
  behind?: boolean;
  bar?: (element: HTMLElement | null) => void;
}) {
  return (
    <li className={cn(behind && "behind")}>
      {icon}
      <span>{name}</span>
      <em>{holds}</em>
      <u>
        <i ref={bar} />
      </u>
    </li>
  );
}
