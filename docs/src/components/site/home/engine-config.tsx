"use client";

import { createContext, type ReactNode, use, useState } from "react";
import type { engineConfig } from "@/content/home";
import { CodeBlock, WindowHead } from "../blocks";
import { Segmented } from "../controls";
import {
  ElasticsearchLogo,
  FalkorDbLogo,
  PostgresLogo,
  RedisLogo,
} from "../logos";
import { fill, Rich } from "../rich";

type Copy = typeof engineConfig;

const LOGOS: Record<string, ReactNode> = {
  Postgres: <PostgresLogo />,
  Redis: <RedisLogo />,
  Elasticsearch: <ElasticsearchLogo />,
  FalkorDB: <FalkorDbLogo />,
};

const ConfigContext = createContext<{
  copy: Copy;
  /** For each part, 0 for Postgres and 1 for its own engine. */
  chosen: readonly number[];
  choose: (part: number, choice: number) => void;
} | null>(null);

function useConfig() {
  const config = use(ConfigContext);
  if (!config) throw new Error("Wrap this in <EngineConfigProvider>");
  return config;
}

/* the note about the choice sits in the chapter's text, away from the switches */
export function EngineConfigProvider({
  copy,
  children,
}: {
  copy: Copy;
  children: ReactNode;
}) {
  const [chosen, setChosen] = useState(() => copy.parts.map((p) => p.starts));
  const choose = (part: number, choice: number) =>
    setChosen((before) => before.with(part, choice));
  return (
    <ConfigContext value={{ copy, chosen, choose }}>{children}</ConfigContext>
  );
}

export function EngineNote() {
  const { copy, chosen } = useConfig();
  const [events, search, graph] = chosen;
  const { notes } = copy;
  const note =
    search && graph
      ? notes.both
      : search
        ? notes.search
        : graph
          ? notes.graph
          : events
            ? notes.events
            : notes.postgres;
  return (
    <p className="muted engine-note">
      <Rich>{note}</Rich>
    </p>
  );
}

export function EngineConfig() {
  const { copy, chosen, choose } = useConfig();
  const yaml = [
    copy.base,
    ...copy.parts.flatMap((part, i) => (chosen[i] ? [part.config] : [])),
  ].join("\n\n");

  return (
    <div className="demo-stack">
      <WindowHead title={copy.file} aside={copy.hint} />
      <div className="engine-config">
        <CodeBlock>{yaml}</CodeBlock>
        <div className="engine-pick">
          {copy.parts.map((part, index) => (
            <div key={part.name}>
              <h3>
                {part.name}
                <span>{part.choices[chosen[index]].note}</span>
              </h3>
              <Segmented
                label={fill(copy.pickLabel, { name: part.name.toLowerCase() })}
                options={part.choices.map(({ label }) => ({
                  id: label,
                  label: (
                    <>
                      {LOGOS[label]}
                      {label}
                    </>
                  ),
                }))}
                isPressed={(choice) => choice === chosen[index]}
                onPress={(choice) => choose(index, choice)}
              />
            </div>
          ))}
          <div>
            <h3>
              {copy.fixed.name}
              <span>{copy.fixed.note}</span>
            </h3>
          </div>
        </div>
      </div>
    </div>
  );
}
