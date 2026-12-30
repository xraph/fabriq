import type { Fact, Hero, NextStep } from "@/components/site/blocks";
import { links, type PageFrame, site } from "./site";

const text =
  "That's one of the things in the next release. It's all merged to main and waiting for a version tag, and v1.10.6 is what you'll get if you install today.";

export const frame: PageFrame = {
  meta: {
    title: "Fabriq's next release",
    description:
      "Rehearse a change before you make it, retry a command safely, or run on Postgres by itself. It's merged to main and comes with the release after v1.10.6.",
  },
  palette: {
    dyes: ["ochre", "weld", "madder"],
    glow: { horizon: "#ecd7a6", middle: "#4e5f55" },
  },
  closing: {
    title: "Get ready for it.<span>v1.10.6 is here today.</span>",
  },
};

export const hero: Hero = {
  title: "Rehearse a change before you make it.",
  text,
  actions: [
    { label: "Watch the releases", href: links.releases },
    { label: "Try main now", href: "#main" },
  ],
  caption: site.simulated,
};

export const rehearsal = {
  label: "Change to rehearse",
  heading: "What it would do",
  changes: [
    {
      name: "Refund an invoice",
      code: `sim, err := f.<b>Simulate</b>(ctx, []command.Command{{
    Entity: "invoice",
    Op:     command.OpPatch,
    AggID:  "INV-2207",
    Patch:  map[string]any{"status": "refunded"},
}})`,
      effects: [
        { name: "INV-2207, status", value: "<s>paid</s><b>refunded</b>" },
        { name: "INV-2207, version", value: "<s>4</s><b>5</b>" },
        { name: "Event", value: "<b>invoice.updated</b>" },
      ],
      total: "1 row and 1 event",
    },
    {
      name: "Solve two tickets",
      code: `sim, err := f.<b>Simulate</b>(ctx, []command.Command{
    solve("1042"),
    solve("1041"),
})`,
      effects: [
        { name: "Ticket 1042, status", value: "<s>waiting</s><b>solved</b>" },
        { name: "Ticket 1041, status", value: "<s>open</s><b>solved</b>" },
        {
          id: "first",
          name: "Event",
          value: "<b>ticket.updated, for 1042</b>",
        },
        {
          id: "second",
          name: "Event",
          value: "<b>ticket.updated, for 1041</b>",
        },
      ],
      total: "2 rows and 2 events",
    },
    {
      name: "Delete a customer",
      code: `sim, err := f.<b>Simulate</b>(ctx, []command.Command{{
    Entity: "customer",
    Op:     command.OpDelete,
    AggID:  "lakeside",
}})`,
      effects: [
        { name: "Lakeside Clinic", value: "<s>version 7</s><b>deleted</b>" },
        { name: "Event", value: "<b>customer.deleted</b>" },
      ],
      total: "1 row and 1 event",
    },
  ] satisfies {
    name: string;
    code: string;
    effects: Fact[];
    total: string;
  }[],
  run: "Now do it for real",
  undo: "Undo",
  before: "Nothing is saved yet. It would be {total}.",
  after: "Saved {total}.",
};

export const upgrade = {
  title: "Works as soon as you upgrade.",
  features: [
    {
      title: "Run on Postgres by itself",
      text: 'Search, graph and events without Redis or any other server. It\'s one setting, for deployments with a single database. <a href="/postgres">See what you get and what you give up</a>',
      code: `postgres:
  dsn: postgres://db/app
  <b>native_fallback: true</b>`,
    },
    {
      title: "Retry without doing it twice",
      text: "Put a key on the command. Send it again and you get the first result back, so a dropped connection doesn't refund anybody twice. Use the same key for something different and it's refused.",
      code: `f.Exec(ctx, command.Command{
    Entity:         "refund",
    Op:             command.OpCreate,
    Payload:        refund,
    <b>IdempotencyKey: "rf-88"</b>,
})

<i>// same key, different refund:</i>
<i>// fabriq: idempotency key "rf-88" reused with different payload</i>`,
    },
    {
      title: "Change one field",
      text: "Send only the columns that changed. Fabriq merges them into the stored row inside the transaction, and the event says which ones they were.",
      code: `f.Exec(ctx, command.Command{
    Entity: "ticket",
    Op:     <b>command.OpPatch</b>,
    AggID:  "1042",
    Patch:  map[string]any{"status": "solved"},
})`,
    },
    {
      title: "More for agents",
      text: 'There are twelve tools, up from nine. The new ones rehearse a write, describe what\'s stored, and fetch only what changed. Ask recall to explain itself and you get the score behind each row and what was dropped. <a href="/agents">Try the budget yourself</a>',
      code: `pack, err := tk.Recall(ctx, agent.RecallRequest{
    Query:   "charged twice",
    Budget:  4000,
    <b>Explain: true</b>,
    Entities: []string{"ticket", "invoice"},
})`,
    },
  ],
};

export const kit = {
  title:
    "<span>Some of it is a kit.</span> These are Go packages you connect yourself.",
  history: {
    title: "Rows as they were",
    text: "Pick the entities worth remembering and every version is kept. Then ask for an invoice at version 3, or as it stood on the last day of the month.",
    code: `hist.<b>GetAsOfTime</b>(ctx,
    "invoice", id, monthEnd)`,
  },
  branch: {
    title: "Branch a customer's data",
    text: "Fork Acme, import new rows into the copy and look at the result. Looking up a row or listing them falls back to the original, as it stood when you forked. Search only finds what you added. A branch can't edit the original's rows yet, and it only sees rows saved after you turned history on.",
    drawing: "A branch leaving Acme's live data",
    copy: "acme__import, two rows added",
    live: "acme, live",
  },
  react: {
    title: "Run your code when a row changes",
    text: "Send the receipt, call the webhook, tell the CRM. A failed attempt is retried with longer waits, three times unless you say otherwise. After that it's parked for you to look at and replay.",
    code: `reactor.<b>Spec</b>{
    Name:       "send-receipt",
    EventTypes: []string{"invoice.updated"},
    Retry:      reactor.RetryPolicy{MaxAttempts: 5},
    Handle:     sendReceipt,
}`,
  },
  policy: {
    title: "Rules for each user",
    text: "Tenants keep companies apart. A row policy decides what one person sees inside theirs, and it covers reads, writes, search, the graph and live queries.",
    code: `safe := policy.<b>Wrap</b>(
    f, reg, onlyMyTeam)`,
  },
  python: {
    title: "Call it from Python",
    text: [
      "A small client with no dependencies. It reads, writes, recalls and follows live queries. Your Go service has to serve the routes it calls. Mount <code>gateway.NewHTTPHandler</code> for rows and recall, add <code>forgeext.NewGateway</code> and Redis if you want live queries, and put your auth in front of both.",
    ],
    code: `from fabriq_client import FabriqClient

client = <b>FabriqClient</b>("https://api.example.com",
                      bearer_token=token)

ticket = client.<b>get</b>("ticket", "1042")
print(ticket.row["status"])`,
  },
  totals: {
    title: "Totals that stay current",
    text: "Feed changes in and get new counts, sums, averages and extremes out, grouped how you like. Nothing runs on a timer.",
    facts: [
      { name: "Open", value: "<b>14</b>" },
      { name: "Waiting", value: "<b>6</b>" },
      { name: "Solved", value: "<b>31</b>" },
    ] satisfies Fact[],
  },
  schema: {
    title: "Catch a missing column in CI",
    text: "Compare your entities with the live database and fail the build when they disagree. You can have it write the migration too, and then read it before you run it.",
    code: `want, err := schemadiff.<b>FromRegistry</b>(reg)
have, err := pg.<b>SnapshotSchema</b>(ctx, "public")

plan := schemadiff.<b>Diff</b>(want, have)
if !plan.Empty() {
    src, err := schemadiff.<b>RenderMigration</b>(plan, opts)
}`,
  },
};

export const main = {
  title: "Try main now. <span>Before there's a tag for it.</span>",
  text: "Clone it and point it at a throwaway Postgres, with pgvector if you want to try vectors. You'll need Go 1.26. The admin API comes up on port 8081.",
  code: `git clone https://github.com/xraph/fabriq
cd fabriq
go run ./cmd/fabriq dev \\
  --domain-pack none --dsn "$DATABASE_URL"`,
};

export const unfinished = {
  title: "Still being written.",
  text: `TypeScript and React clients, with a hook that keeps a list on screen up to date. They're part of the <a href="${links.admin}">Fabriq Admin</a> project and aren't on npm yet, so they won't arrive with this release.`,
};

export const further: NextStep[] = [
  {
    title: "Run it on one Postgres",
    text: "The biggest change in the release",
    href: "/postgres",
  },
  {
    title: "How a write gets around",
    text: "From your handler to an open screen",
    href: "/how-it-works",
  },
];
