import type { Fact, Hero, NextStep } from "@/components/site/blocks";
import { type Comparison, no, partly, yes } from "@/components/site/comparison";
import { type PageFrame, site } from "./site";

const text =
  "Maybe not. Plenty of products are happy on plain Postgres, and some are better off with change data capture. Answer four questions and you'll have a good idea.";

export const frame: PageFrame = {
  meta: { title: "Do you need Fabriq", description: text },
  palette: {
    dyes: ["madder", "woad", "ochre"],
    glow: { horizon: "#e6c2a4", middle: "#46606d" },
  },
  closing: {
    title: "Sounds like a fit?<span>Start with one table.</span>",
  },
};

export const hero: Hero = {
  title: "Do you need Fabriq?",
  text,
  actions: [site.start, { label: "See the comparison", href: "#table" }],
  caption: "It runs in your browser. Your answers aren't sent anywhere.",
};

export const quiz = {
  title: "Four questions",
  suggestion: "Our suggestion",
  /* the first answer to each is 0, the second 1 */
  questions: [
    {
      id: "writers",
      question: "Who writes to your tables?",
      answers: ["One Go service", "Several programs"],
      starts: 0,
    },
    {
      id: "copies",
      question: "What do you copy the data into?",
      answers: ["Nothing yet", "Search, graph, screens"],
      starts: 1,
    },
    {
      id: "customers",
      question: "Who are your customers?",
      answers: ["One company", "Many, kept apart"],
      starts: 1,
    },
    {
      id: "code",
      question: "Can you change the code that saves?",
      answers: ["Yes", "No"],
      starts: 0,
    },
  ],
  results: {
    captureForMany: {
      title: "Change data capture",
      text: "It reads the database log, so it catches writes from any program, including ones you can't change. You'll have to keep customers apart in each copy yourself.",
    },
    captureForOne: {
      title: "Change data capture",
      text: "It reads the database log, so it catches writes from any program, including ones you can't change. You'll run a connector, and usually Kafka.",
    },
    plainForManyFixedCode: {
      title: "Plain Postgres",
      text: "Nothing is copied anywhere, so there's nothing to keep in step. Keeping customers apart is the hard part, because row-level security needs the code to say who is asking. A database for each one may be easier.",
    },
    plainForMany: {
      title: "Plain Postgres",
      text: "Nothing is copied anywhere, so there's nothing to keep in step. Turn on row-level security to keep customers apart.",
    },
    plainForOne: {
      title: "Plain Postgres",
      text: "Nothing is copied anywhere, so there's nothing to keep in step. Enjoy it while it lasts.",
    },
    fabriqForMany: {
      title: "Fabriq",
      text: "Your service owns its writes and has copies to feed, so one call can do both. It keeps customers apart in every copy too.",
    },
    fabriqForOne: {
      title: "Fabriq",
      text: "Your service owns its writes and has copies to feed, so one call can do both. You'll still name a tenant on each call, even if there's only one.",
    },
    fabriqLater: {
      title: "Postgres now, Fabriq when you add search",
      text: "Row-level security is enough for today. Fabriq starts to pay off with your first copy.",
    },
    notNeeded: {
      title: "Plain Postgres",
      text: "One company, one database and no copies. You don't have the problem Fabriq solves.",
    },
  },
};

export const ways: { title: string; table: Comparison } = {
  title:
    "Three ways to keep a copy in step. <span>Search, a graph, a cache or a screen.</span>",
  table: {
    corner: "Question",
    heads: ["Writing twice", "Change data capture", "Fabriq"],
    rows: [
      {
        question: "A process dies mid-write",
        cells: [
          no("One engine has the row and the other never hears about it"),
          yes("Safe, it reads the database log"),
          yes("Safe, the row and its event share a transaction"),
        ],
      },
      {
        question: "Which writes it catches",
        cells: [
          no("The ones someone remembered to copy"),
          yes("Every write to the database, from any program"),
          partly("Every write that goes through Fabriq"),
        ],
      },
      {
        question: "An update arrives late",
        cells: [
          no("It can overwrite a newer one"),
          partly("Depends on what you write at the other end"),
          yes("Skipped, because each copy knows its version"),
        ],
      },
      {
        question: "Reading right after a write",
        cells: [
          yes("It's there, if both writes worked"),
          partly("You find your own way to wait"),
          yes("Wait for that version, with a deadline"),
        ],
      },
      {
        question: "Starting a copy again",
        cells: [
          no("You write a script"),
          partly("Take a new snapshot and replay it"),
          yes("Rebuild from Postgres while people use the old copy"),
        ],
      },
      {
        question: "Keeping customers apart downstream",
        cells: [
          no("Yours to build"),
          no("Yours to build"),
          yes("Built into every engine"),
        ],
      },
      {
        question: "Reading it back",
        cells: [
          partly("A client library per engine"),
          partly("A client library per engine"),
          yes("One Go API, with live queries and agent recall"),
        ],
      },
      {
        question: "What you run",
        cells: [
          yes("Nothing extra"),
          partly("A connector, and usually Kafka"),
          partly(
            "A worker and Redis today, just the worker in the next release",
          ),
        ],
      },
      {
        question: "Changing your code",
        cells: [
          yes("A few lines per copy"),
          yes("None in the service that saves"),
          partly("Every save for that table goes through one call"),
        ],
      },
    ],
  },
};

export const fit = {
  good: {
    title: "It's probably a good fit if",
    points: [
      "You write Go, and your service owns the tables it saves to",
      "You sell to companies, and their data has to stay apart in search and the graph as well",
      "You've been paged because search didn't match the database",
      "Agents or live screens need the same rows your API does",
    ],
  },
  bad: {
    title: "Skip it if",
    points: [
      "Other programs write to the same tables, because Fabriq only sees writes made through it",
      "Your backend isn't in Go. The other clients talk to a Go service",
      "You have one database and nothing copied out of it",
    ],
  },
};

export const moving = {
  title:
    "You don't have to move everything. <span>Go one table at a time.</span>",
  table: {
    title: "Get the table ready",
    text: "Fabriq needs three columns on it, and a row-level security policy. You write that migration, so nothing happens to your schema without you.",
    facts: [
      { name: "<code>id</code>", value: "You have this" },
      { name: "<code>tenant_id</code>", value: "Maybe this" },
      { name: "<code>version</code>", value: "<b>Probably new</b>" },
    ] satisfies Fact[],
  },
  entity: {
    title: "Describe it once",
    text: "Say which fields are searchable and what it links to. That's where search, the graph and live queries get their instructions.",
    code: `registry.EntitySpec{
    Name:  "ticket",
    Kind:  registry.KindAggregate,
    Model: (*Ticket)(nil),
}`,
  },
  writes: {
    title: "Send its writes through Fabriq",
    text: "Every one of them, including that script somebody runs on Fridays. Then rebuild search from Postgres and delete the old sync job.",
    facts: [
      { name: "<code><s>db.Save(ctx, ticket)</s></code>" },
      { name: "<code><s>search.Index(ctx, ticket)</s></code>" },
      { name: "<code><b>f.Exec(ctx, cmd)</b></code>" },
    ] satisfies Fact[],
  },
};

export const further: NextStep[] = [
  {
    title: "How a write gets around",
    text: "From your handler to an open screen",
    href: "/how-it-works",
  },
  {
    title: "Run it on one Postgres",
    text: "The smallest way to start, in the next release",
    href: "/postgres",
  },
];
