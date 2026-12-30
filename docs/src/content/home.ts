import type { Fact } from "@/components/site/blocks";
import { no, partly, yes } from "@/components/site/comparison";
import type { ChapterContent } from "@/components/site/home/journey";
import { links, type PageFrame, site } from "./site";

export const frame: PageFrame = {
  meta: {
    title: "Fabriq",
    description:
      "Write a row once in Go. Search, the graph and every open screen follow.",
  },
  palette: {
    dyes: ["madder", "indigo", "ochre"],
    glow: { horizon: "#e9b98d", middle: "#44657c" },
  },
  closing: {
    title: "Start with one entity.<span>Keep the Postgres you have.</span>",
  },
};

export const hero = {
  title: "Delete your sync jobs.",
  text: "Write a row once in Go. Search, the graph and every open screen follow.",
  actions: [site.start, site.readDocs] as [
    typeof site.start,
    typeof site.readDocs,
  ],
  caption: site.simulated,
};

/* the help desk in the opening window */
export const desk = {
  account: { initial: "A", name: "Acme", plan: "Support desk" },
  menu: [
    { icon: "tickets", label: "Tickets", count: 5 },
    { icon: "customers", label: "Customers", count: 42 },
    { icon: "invoices", label: "Invoices", count: 310 },
  ],
  team: { title: "Your team", viewing: ["Jo is viewing", "Mika is viewing"] },
  list: { title: "Tickets", aside: "Your app" },
  activity: "Activity",
  statusLabel: "Ticket status",
  statuses: [
    { label: "Open", color: "#ff9a80" },
    { label: "In progress", color: "#efb866" },
    { label: "Waiting", color: "#9db4ef" },
    { label: "Solved", color: "#9fd3b4" },
  ],
  tickets: [
    {
      id: "1042",
      title: "Charged twice",
      customer: "Northwind",
      status: 1,
      version: 24,
    },
    {
      id: "1041",
      title: "Can't add an admin",
      customer: "Alpine Foods",
      status: 0,
      version: 3,
    },
    {
      id: "1039",
      title: "Export is missing rows",
      customer: "Lakeside Clinic",
      status: 2,
      version: 11,
    },
    {
      id: "1037",
      title: "Renewal terms",
      customer: "Northwind",
      status: 1,
      version: 7,
    },
    {
      id: "1036",
      title: "Invoice went to the wrong inbox",
      customer: "Contoso",
      status: 3,
      version: 9,
    },
  ],
  /* the agent reads Postgres; the worker carries changes to the rest */
  sources: ["Postgres", "Agent"],
  copies: ["Search", "Graph", "Open screens"],
  heading: "Ticket {id}, {customer}",
  version: "v{version}",
  behind: "v{version}, {count} behind",
  notes: {
    saved: "<b>Ticket {id}</b> v{version} saved with its event",
    reached: "<b>Ticket {id}</b> v{version} reached search, graph and screens",
    stopped: "Worker stopped",
    started: "Worker started",
  },
  says: {
    level: "Every copy matches Postgres.",
    delivering: "v{version} is saved. The worker is delivering it.",
    stopped: "The worker is stopped. Change the status and see what happens.",
    waitingOne:
      "{count} change waiting in Postgres. Nothing is lost, and your app still works.",
    waitingMany:
      "{count} changes waiting in Postgres. Nothing is lost, and your app still works.",
  },
  stop: "Stop the worker",
  start: "Start the worker",
};

export const engines = {
  label: "Engines Fabriq works with",
  names: [
    "Postgres",
    "Redis",
    "Elasticsearch",
    "OpenSearch",
    "FalkorDB",
    "TimescaleDB",
    "ClickHouse",
    "DuckDB",
  ],
} as const;

/* the three chapters the page travels through sideways */
export const journey = {
  label: "How Fabriq works",
  navLabel: "Chapters",
};

export const write: ChapterContent = {
  id: "write",
  tab: "One write",
  title:
    "<span>Your handler makes five calls.</span> If the pod dies after the first, nobody finds out.",
  points: [
    {
      title: "One transaction",
      text: "The row and its event commit together in Postgres, so there's never one without the other.",
    },
    {
      title: "Version checks",
      text: "Pass the version you read. If someone saved first, you get a conflict error.",
    },
    {
      title: "Live screens",
      text: "Subscribe to a query and the rows on screen change when the data does.",
    },
    {
      title: "One way to read",
      text: 'Rows, search, graph and vectors come back through one typed Go API. <a href="/how-it-works">Follow one write</a>',
    },
  ],
};

export const crash = {
  today: "Your handler today",
  calls: [
    "db.Save(ctx, ticket)",
    "search.Index(ctx, ticket)",
    "graph.Merge(ctx, ticket)",
    "cache.Delete(ctx, ticket.ID)",
    "hub.Broadcast(ctx, ticket)",
  ],
  done: "Done",
  lost: "Never ran",
  withFabriq: "With Fabriq",
  code: `f.<b>Exec</b>(ctx, command.Command{
    Entity:  "ticket",
    Op:      command.OpUpdate,
    AggID:   id,
    Payload: ticket,
})`,
  deliveries: ["Row and event", "Search and graph", "Cache and screens"],
  saved: "Saved",
  delivered: "Delivered",
  waiting: "After restart",
  before:
    "Both handlers save the same ticket. Crash the pod right after the first write.",
  after:
    "On the left, four systems are now wrong and only a customer will tell you. On the right, the event was already saved, so the worker finishes the job.",
  crash: "Crash the pod",
  reset: "Start over",
};

export const postgres: ChapterContent = {
  id: "postgres",
  tab: "Just Postgres",
  title:
    "<span>Run all of it on</span> the Postgres you already have. <span>Add an engine when you outgrow a table.</span>",
  upcoming: true,
  points: [
    {
      title: "What your Postgres needs",
      text: "pgvector for vectors, and PostGIS if you look things up by location. TimescaleDB is optional, so a managed Postgres that doesn't ship it will do.",
    },
    {
      title: "When it's not enough",
      text: "This mode is for a single database. If you split customers across shards or databases, you'll run the dedicated engines.",
    },
  ],
};

export const engineConfig = {
  file: "config.yaml",
  hint: "Try swapping one",
  base: "postgres:\n  dsn: postgres://db/app\n  native_fallback: true",
  pickLabel: "Engine for {name}",
  /* the first choice in each is Postgres itself; `starts` is the one shown first */
  parts: [
    {
      name: "Events",
      starts: 0,
      choices: [
        { label: "Postgres", note: "A table, with LISTEN and NOTIFY" },
        { label: "Redis", note: "Redis Streams" },
      ],
      config: "<mark>redis:</mark>\n  addr: redis:6379",
    },
    {
      name: "Search",
      starts: 1,
      choices: [
        { label: "Postgres", note: "Built-in full-text search" },
        { label: "Elasticsearch", note: "Or an OpenSearch cluster" },
      ],
      config: "<mark>elasticsearch:</mark>\n  addrs: [https://es:9200]",
    },
    {
      name: "Graph",
      starts: 0,
      choices: [
        { label: "Postgres", note: "Common read-only Cypher" },
        { label: "FalkorDB", note: "More Cypher and long paths" },
      ],
      config: "<mark>falkordb:</mark>\n  addr: falkordb:6379",
    },
  ],
  fixed: { name: "Vectors", note: "pgvector, in either setup" },
  notes: {
    postgres:
      'One connection string, one backup, one thing to monitor. <a href="/postgres">How it works on one Postgres</a>',
    events: "Your Go code stays the same. Events now go through Redis.",
    search:
      'Your Go code stays the same. The new search engine starts out empty, so you fill it from Postgres. <a href="/postgres#swap">See the steps</a>',
    graph:
      'Your Go code stays the same. The new graph engine starts out empty, so you fill it from Postgres. <a href="/postgres#swap">See the steps</a>',
    both: 'Your Go code stays the same. The new engines start out empty, so you fill them from Postgres. <a href="/postgres#swap">See the steps</a>',
  },
};

export const agents: ChapterContent = {
  id: "agents",
  tab: "Agents",
  title:
    "<span>Give your agent everything about</span> one customer, <span>and no way to reach another.</span>",
  points: [
    {
      title: "Scoped by your auth",
      text: "The tenant comes from verified claims, so a clever prompt can't change it.",
    },
    {
      title: "Read-only until you say so",
      text: "You list the entities and operations an agent may write. Everything else is refused.",
    },
    {
      title: "Go or HTTP",
      text: "Call it in-process, or serve the same tools over HTTP to programs that aren't written in Go.",
    },
    {
      title: "See why a row was picked",
      upcoming: true,
      text: 'You get the score from each source, plus whatever was dropped. <a href="/agents">Try it with a budget</a>',
    },
  ],
};

export const recall = {
  label: "Signed-in customer",
  question: "Which customers were charged twice this month?",
  heads: ["Packed for the agent", "Search", "Vectors", "Graph"],
  missing: "Not found",
  /* `ranks` is the row's place in search, vectors and the graph; 0 is absent */
  customers: [
    {
      name: "Signed in as Acme",
      rows: [
        {
          title: "Invoice charged twice",
          text: "Northwind, 3 December. Two payments of $1,240 for one invoice.",
          ranks: [1, 1, 2],
        },
        {
          title: "INV-2207",
          text: "Northwind, $1,240.00. Paid twice on 2 December.",
          ranks: [2, 0, 1],
        },
        {
          title: "Refund not showing yet",
          text: "Alpine Foods, 11 December. Second charge already reversed.",
          ranks: [0, 2, 0],
        },
      ],
    },
    {
      name: "Signed in as Globex",
      rows: [
        {
          title: "Billed for two workspaces",
          text: "Lakeside Clinic, 8 December. They only opened one.",
          ranks: [1, 1, 2],
        },
        {
          title: "INV-0914",
          text: "Lakeside Clinic, $310.00. Same period as INV-0913.",
          ranks: [0, 0, 1],
        },
        {
          title: "Two receipts, one order",
          text: "Contoso, 14 December. The second receipt was a resend.",
          ranks: [2, 2, 0],
        },
      ],
    },
  ],
};

export const enterprise = {
  title:
    "<span>Built for the customer who sends</span> a security questionnaire.",
  isolation: {
    title: "Keep customers as far apart as they ask for",
    text: 'Every call needs a tenant and fails without one. You pick how they\'re stored, one level per deployment. Row-level security, a graph per tenant, routed search indexes and prefixed Redis keys do the rest, and you read and write the same way whichever you pick. <a href="/enterprise">Read the answers to the questionnaire</a>',
  },
  rebuild: {
    title: "Rebuild search while people are using it",
    text: "Search and graph are copies of what's in Postgres, so you can throw either one away. Reads move to the fresh copy in one step.",
    code: `rb, err := stores.<b>SearchRebuilder</b>(reg)

<i>// one customer at a time</i>
_, _, err = rb.<b>Rebuild</b>(ctx, "acme")`,
  },
  admin: {
    title: "See what one tenant sees",
    text: `<a href="${links.admin}">Fabriq Admin</a> is an open-source console for browsing rows, search, the graph and live events, one customer at a time.`,
    screenshot:
      "Fabriq Admin overview for one tenant, with its API capabilities and engines",
  },
  clients: {
    title: "For the parts that aren't Go",
    text: "A Python client arrives with the next release. TypeScript and React clients are still being written, including this hook that keeps a list on screen up to date.",
    file: "TicketList.tsx",
    code: `function TicketList() {
  const { rows } = <b>useLiveQuery</b>(client, {
    body: { entity: "ticket" },
  })
  return rows.map(renderTicket)
}`,
  },
};

export const isolation = {
  label: "Isolation level",
  customers: ["Acme", "Globex", "Initech", "Alpine", "Fabrikam", "Contoso"],
  starts: 3,
  /* `stores` names each place and the customers in it; `each` gives every customer their own */
  levels: [
    {
      name: "Shared tables",
      stores: [{ name: "app", holds: [0, 1, 2, 3, 4, 5] }],
      lead: "Row-level security keeps them apart.",
      text: "One database with shared tables. This is where you start.",
    },
    {
      name: "Sharded",
      stores: [
        { name: "shard_1", holds: [0, 3, 4] },
        { name: "shard_2", holds: [1, 2, 5] },
      ],
      lead: "Each tenant's rows live on one shard.",
      text: "Placed by hash, or pinned by you. Collaborative documents all stay on the first shard.",
    },
    {
      name: "Own schema",
      each: "{name}",
      lead: "Each tenant gets its own tables.",
      text: "One database, and thousands of tenants per cluster.",
    },
    {
      name: "Own database",
      each: "{name}_db",
      lead: "Each tenant gets its own backup, restore and region.",
      text: "Plan for hundreds per cluster, then add clusters.",
    },
  ],
};

export const rebuild = {
  title: "Search index",
  oldCopy: "tickets, old copy",
  newCopy: "tickets, new copy",
  serving: "Serving reads",
  unused: "Not in use",
  filled: "{percent}% filled",
  running: "New writes go to both",
  switched: "Switched over",
  run: "Run the rebuild",
  again: "Run it again",
};

export const next = {
  title:
    "What's in the next release.<br><span>It's all merged to main and waiting for a version tag.</span>",
  simulate: {
    title: "Try a change without making it",
    text: "See every row a command would touch and every event it would send. Agents can ask for the same preview.",
    facts: [
      { name: "<code>f.Simulate(ctx, cmds)</code>" },
      { name: "INV-2207", value: "<s>paid</s><b>refunded</b>" },
      { name: "Ticket 1042", value: "<s>waiting</s><b>solved</b>" },
      { name: "Nothing saved", quiet: true },
    ] satisfies Fact[],
  },
  history: {
    title: "Rows as they were",
    text: "Read any invoice by version or by date, for the entities where you turn history on.",
    label: "Version of the invoice",
    when: "INV-2207, version {version}, {date}",
    spoken: "Version {version}, {state}",
    starts: 3,
    versions: [
      { date: "1 December, 09:00", state: "Draft for $1,240" },
      { date: "1 December, 09:12", state: "Sent to Northwind" },
      { date: "2 December, 14:03", state: "Paid" },
      { date: "2 December, 14:04", state: "Paid twice" },
      { date: "5 December, 10:30", state: "Second payment refunded" },
    ],
  },
  totals: {
    title: "Totals that stay live",
    text: "A Go package that keeps counts, sums and averages current as rows change, with no query on a timer.",
    counts: [
      { label: "Open", count: 42 },
      { label: "In progress", count: 27 },
      { label: "Waiting", count: 17 },
      { label: "Solved", count: 35 },
    ],
  },
  branch: {
    title: "Branch a customer's data",
    text: "Fork a tenant, import new rows into the copy, and leave the original alone. The branch stores only what you add.",
    drawing: "A branch leaving a customer's data",
    copy: "Acme, trial import",
    live: "Acme, live",
  },
  reactions: {
    title: "Reactions that retry",
    text: "Run your code when a row changes. It backs off, tries again, and parks what still fails so you can replay it.",
    attempt: "Send receipt, try {n}",
    failed: "Timed out",
    parked: "Parked for you",
    sent: "Sent",
    replay: "Replay it",
    reset: "Reset",
  },
  once: {
    title: "Send it twice, refund it once",
    text: "Reuse a key and you get the first result back, so a retry from a flaky phone can't charge anyone again.",
    rows: [
      { id: "first", name: "Refund, key rf-88", value: "<b>Refunded</b>" },
      {
        id: "retry",
        name: "Refund, key rf-88",
        value: "Same result returned",
        tone: "muted",
      },
      { id: "total", name: "Money sent", value: "Once" },
    ] satisfies Fact[],
  },
  more: { label: "See everything in the next release", href: "/whats-next" },
};

export const compare = {
  title:
    "Three ways to keep engines in step.<br><span>Fabriq isn't always the right one.</span>",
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
        question: "Keeping tenants apart downstream",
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
        question: "Pick it when",
        cells: [
          { text: "You're prototyping" },
          { text: "Services in several languages write to one database" },
          { text: "You write Go and want one way to write" },
        ],
      },
    ],
  },
  more: { label: "Find out if you need it", href: "/compare" },
};
