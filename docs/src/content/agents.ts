import type { Fact, Hero, NextStep } from "@/components/site/blocks";
import { type PageFrame, site } from "./site";

const text =
  "Ask a question and set a token budget. Fabriq looks in search, vectors and the graph, ranks what it finds, and returns current rows for one customer.";

export const frame: PageFrame = {
  meta: { title: "Fabriq for agents", description: text },
  palette: {
    dyes: ["cochineal", "ochre", "indigo"],
    glow: { horizon: "#f0c3b2", middle: "#533a5e" },
  },
  closing: {
    title: "Give your agent one entity.<span>See what it does with it.</span>",
  },
};

export const hero: Hero = {
  title: "Your agent only needs the right rows.",
  text,
  actions: [site.start, site.readDocs],
  caption:
    "Simulated in your browser with example data. The ranking maths is the real formula.",
};

export const recall = {
  question: "Why does Northwind want a refund?",
  customer: "Acme",
  sourcesLabel: "Sources that are up",
  sources: ["Vectors", "Search", "Graph"],
  offlineSource: "{name}, offline",
  budget: {
    label: "Token budget",
    min: 200,
    max: 1700,
    step: 50,
    starts: 900,
    used: "{used} of {budget} used",
    spoken: "{budget} tokens, {count} rows fit",
  },
  /* `ranks` is the row's place in each of the sources; 0 is absent */
  rows: [
    {
      name: "Ticket 1042",
      text: "Charged twice",
      tokens: 310,
      ranks: [1, 1, 0],
    },
    {
      name: "INV-2207",
      text: "Paid twice on 2 December",
      tokens: 180,
      ranks: [3, 3, 1],
    },
    {
      name: "Northwind",
      text: "Customer since 2021",
      tokens: 240,
      ranks: [0, 4, 2],
    },
    {
      name: "Refund policy",
      text: "Help article",
      tokens: 420,
      ranks: [4, 0, 0],
    },
    {
      name: "Order 5518",
      text: "What INV-2207 was for",
      tokens: 160,
      ranks: [0, 0, 3],
    },
    {
      name: "Ticket 1019",
      text: "Refund took nine days",
      tokens: 290,
      ranks: [2, 2, 0],
    },
  ],
  fits: "{count} of {total} rows fit. Tokens, then score",
  none: "No rows",
  foundBy: "Found by {sources}",
  leftOut: "Left out",
  notes: {
    allUp:
      "All three sources answered. Take one offline and see what drops out.",
    oneDown:
      "{names} is offline. You still get an answer, with a warning in the result.",
    twoDown:
      "{names} are offline. You still get an answer, with a warning in the result.",
    onlyGraph:
      "The graph follows links from search and vector hits, so by itself it has nowhere to start.",
    allDown: "Every source is offline, so there is nothing to return.",
  },
};

export const picking = {
  title: "How a row gets picked. <span>You can check every step.</span>",
  look: {
    title: "Look in three places",
    text: "The graph starts from the best hits and follows the links you declared, so a ticket that points to an invoice brings the invoice along.",
    facts: [
      { name: "Vectors", value: "Close in meaning" },
      { name: "Search", value: "Same words" },
      { name: "Graph", value: "One step away" },
    ] satisfies Fact[],
  },
  rank: {
    title: "Rank by position",
    text: "A row that does well in two places beats one that tops a single list. Matches are ranked one type after another in the order you list them, so put the type you care about most first.",
    formula: "1 / (60 + rank)",
    note: "added up over each source",
  },
  fresh: {
    title: "Read it fresh",
    text: "Rows are loaded from Postgres at the end. If search is a bit behind, your agent still gets today's row.",
    facts: [
      { name: "In the index", value: "<s>Waiting</s>" },
      { name: "In Postgres", value: "<b>Solved</b>" },
    ] satisfies Fact[],
  },
  stop: {
    title: "Stop at the budget",
    text: "Rows go in best first until the next one won't fit. You're told how many were left out.",
    facts: [
      { name: "Ticket 1042", value: "310" },
      { name: "INV-2207", value: "180" },
      { name: "Refund policy", value: "Left out", quiet: true },
    ] satisfies Fact[],
  },
};

export const writing = {
  title: "<span>Reading is the easy part.</span> Now let it write something.",
  policy: {
    title: "It can only write what you list",
    text: "Start with nothing allowed and add what you're comfortable with. Tick a few, then send the agent's request.",
  },
  rehearse: {
    title: "See it before it happens",
    text: "The agent, or the person approving it, can run the write as a rehearsal and read what would change.",
    facts: [
      { name: "<code>simulate_remember</code>" },
      { name: "Ticket 1042, status", value: "<s>Waiting</s><b>Solved</b>" },
      { name: "Event", value: "ticket.updated" },
      { name: "Nothing saved", quiet: true },
    ] satisfies Fact[],
  },
  tenant: {
    title: "The model never picks the customer",
    text: "Your auth middleware does, from the signed-in user. There's no tenant field in the tools, so there's nothing for a clever prompt to fill in.",
    code: `ctx, err := tenant.<b>WithTenant</b>(
    ctx, claims.Tenant)

pack, err := tk.<b>Recall</b>(ctx, req)`,
  },
  tools: {
    title: "The same tools over HTTP",
    text: "Go agents call them in-process. Other programs can list and call them over HTTP using MCP's messages, with your auth in front. Fabriq doesn't answer MCP's opening handshake yet, so an off-the-shelf MCP client won't connect to it. The three in gold come with the next release.",
    upcoming: ", next release",
    list: [
      { name: "recall", text: "A ranked pack of rows inside a budget" },
      { name: "vector_similar", text: "Rows with a similar meaning" },
      { name: "search", text: "Full-text search" },
      { name: "graph_traverse", text: "Read-only Cypher" },
      { name: "get", text: "One row by ID" },
      { name: "remember", text: "A write, if you allowed it" },
      {
        name: "simulate_remember",
        text: "A rehearsal of that write",
        upcoming: true,
      },
      {
        name: "describe_fabric",
        text: "What exists and what it may change",
        upcoming: true,
      },
      { name: "map", text: "An outline of what is stored" },
      { name: "digest", text: "One summary and its children" },
      { name: "resolve", text: "Look something up by its hash" },
      {
        name: "reground",
        text: "Only what changed since last time",
        upcoming: true,
      },
    ] as { name: string; text: string; upcoming?: boolean }[],
  },
};

export const writePolicy = {
  allow: "You allow",
  asks: "The agent asks to",
  rule: "{entity}: {op}",
  rules: [
    { entity: "note", op: "create", ask: "Add a note", allowed: true },
    {
      entity: "ticket",
      op: "update",
      ask: "Solve ticket 1042",
      allowed: false,
    },
    {
      entity: "ticket",
      op: "delete",
      ask: "Delete ticket 1042",
      allowed: false,
    },
  ],
  idle: "The answer shows up here.",
  saved: "Saved.",
  savedAs: "{entity}.{op}d, and it's an ordinary event like any other write",
  refused: 'agent: write not_allowed: {op} on "{entity}" not permitted',
};

export const models = {
  title:
    "Bring whichever model you like. <span>Fabriq stores the vectors and you make them.</span>",
  text: "You supply an embedder with two methods. Vectors are 768 wide for now, so pick a model that matches. The next release adds a client for OpenAI, Ollama, vLLM and LiteLLM, and you can skip embeddings altogether: recall still works on search and the graph, and tells you it had less to go on.",
  code: `type <b>Embedder</b> interface {
    Embed(ctx context.Context,
        texts []string) ([][]float32, error)
    Dims() int
}`,
};

export const further: NextStep[] = [
  {
    title: "Keep customers apart",
    text: "What stops an agent crossing over",
    href: "/enterprise",
  },
  {
    title: "What's in the next release",
    text: "More tools, dry runs and a Python client",
    href: "/whats-next",
  },
];
