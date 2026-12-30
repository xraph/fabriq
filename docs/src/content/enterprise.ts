import type { Fact, Hero, NextStep } from "@/components/site/blocks";
import type { Cell, Comparison } from "@/components/site/comparison";
import { type PageFrame, site } from "./site";

const text =
  "Where does the data live, and who else can reach it? You'll have a straight answer, with a command or an error message to back it up.";

export const frame: PageFrame = {
  meta: { title: "Fabriq for enterprise", description: text },
  palette: {
    dyes: ["walnut", "madder", "ochre"],
    glow: { horizon: "#e8bb96", middle: "#4d4a55" },
  },
  closing: {
    title: "Start on shared tables.<span>Move the big customers later.</span>",
  },
};

export const hero: Hero = {
  title: "Bring on the security questionnaire.",
  text,
  actions: [site.start, { label: "Compare the options", href: "#levels" }],
  caption: "An example form with sample data. Your buyer's will be longer.",
};

export const questionnaire = {
  title: "Vendor security review",
  progress: "{seen} of {total} answered",
  questions: [
    {
      question: "Can another customer ever see our data?",
      answer:
        "Every call has to name a customer, and Postgres filters rows by it, even in SQL you write by hand. A call without one is refused before it reaches a database.",
      proof: "fabriq: no tenant in context",
    },
    {
      question: "Can we have a database to ourselves?",
      answer:
        "Yes. Your rows get their own Postgres database, with the same row-level security switched on inside it.",
      proof: "fabriq tenant provision acme --cluster eu-1",
    },
    {
      question: "Will our data stay in the EU?",
      answer:
        "Your Postgres rows stay on the cluster we pick for you. Search, the graph and Redis run wherever we deploy them, so those go in the EU too.",
      proof: `ClusterDSNs: map[string]string{
    "eu-1": "postgres://fabriq_app@pg-eu-1:5432/postgres",
}`,
    },
    {
      question: "Can you restore only our data?",
      answer:
        "Yes, when you have your own schema or database. A backup of it holds your rows and nobody else's.",
      proof: "pg_dump -n tenant_acme app",
    },
    {
      question: "What happens when we leave?",
      answer:
        "With your own schema or database, we suspend you and requests stop within about 30 seconds. A person deletes your data after the period in the contract.",
      proof: "fabriq tenant suspend acme",
    },
    {
      question: "How would you know if this failed?",
      answer:
        "On shared tables, a counter goes up when our code builds a query that skips the check and gets refused. We alert on anything above zero.",
      proof: "fabriq_tenant_hook_trips_total",
    },
  ],
};

export const attempts = {
  title:
    "Try to read another customer's tickets. <span>You're signed in as Acme.</span>",
  label: "Ways to try",
  starts: 1,
  list: [
    {
      name: "Forget to say who is asking",
      code: "f.<b>Exec</b>(context.Background(), cmd)",
      refused: true,
      result: "fabriq: no tenant in context",
      why: "It never reaches Postgres. Every entry point checks first, and there's no default customer to fall back on.",
    },
    {
      name: "Write your own SQL",
      code: `f.Relational().<b>Query</b>(ctx, &rows,
    \`SELECT * FROM tickets
     WHERE tenant_id = $1\`, "globex")`,
      refused: false,
      result: "0 rows",
      why: "Row-level security adds Acme's filter to whatever you write, so Globex's rows aren't there to find.",
    },
    {
      name: "Slip in someone else's ID",
      code: `f.<b>Exec</b>(ctx, command.Command{
    Entity:  "ticket",
    Op:      command.OpCreate,
    Payload: &Ticket{TenantID: "globex"},
})`,
      refused: true,
      result:
        'command 0 (created ticket): fabriq: payload tenant_id "globex" does not match context tenant "acme"',
      why: "The write is refused outright. Fabriq won't quietly correct it, because somebody should look at that code.",
    },
    {
      name: "Go around Fabriq",
      code: `var rows []*Ticket
stores.Postgres.<b>Driver</b>().
    NewSelect(&rows).Scan(ctx)`,
      refused: true,
      result:
        'fabriq: pool-path SELECT on tenant table "tickets" (tenant tables are only reachable through stamped transactions): fabriq: tenant guard tripped',
      why: "The query builder on the raw handle has a guard as well, and this refusal moves the counter you alert on. Raw SQL on that handle isn't refused, but row-level security gives it 0 rows.",
    },
    {
      name: "Connect as a superuser",
      code: `FABRIQ_ADMIN_API=true
FABRIQ_POSTGRES_DSN=postgres://<b>postgres</b>@db/app

fabriq serve`,
      refused: true,
      result:
        "fabriq: the serving role bypasses row-level security (superuser or BYPASSRLS), so tenants would not be isolated; connect as a NOSUPERUSER NOBYPASSRLS role (fabriq migrate app-role) or set FABRIQ_ALLOW_RLS_BYPASS=true for local development",
      why: "Superusers ignore row-level security, so the server won't start as one while the admin API is on. With it off, shared and sharded tables aren't checked until you add forgeext.WithRequireRLS. With a schema or database per customer, a superuser is refused either way, but a BYPASSRLS role isn't.",
    },
  ],
};

const cells = (...texts: [string, string, string, string]): Cell[] =>
  texts.map((words) => ({ text: words }));

export const levels: { title: string; table: Comparison; note: string } = {
  title:
    "<span>Four ways to store customers.</span> You read and write the same way in all of them.",
  table: {
    corner: "Question",
    heads: ["Shared tables", "Sharded", "Own schema", "Own database"],
    rows: [
      {
        question: "What keeps them apart",
        cells: cells(
          "Row-level security, plus a guard behind it",
          "The same, with customers spread over several databases",
          "A schema each, then row-level security and the guard",
          "A database each, with row-level security inside",
        ),
      },
      {
        question: "Back up one customer",
        cells: cells(
          "Filtered export",
          "Filtered export",
          "<code>pg_dump -n tenant_acme</code>",
          "Dump the whole database",
        ),
      },
      {
        question: "Customers per cluster",
        cells: cells(
          "As many as one database can hold",
          "As many as each shard can hold",
          "Hundreds to thousands",
          "Hundreds",
        ),
      },
      {
        question: "Add a customer",
        cells: cells(
          "Nothing to do, just write",
          "Nothing to do, just write",
          "One command",
          "One command",
        ),
      },
      {
        question: "Live queries",
        cells: cells("Yes", "Not yet", "Yes", "Yes"),
      },
      {
        question: "Collaborative documents",
        cells: cells(
          "In the same database",
          "All on the first shard",
          "In the customer's schema",
          "In the customer's database",
        ),
      },
      {
        question: "Connection pools",
        cells: cells(
          "One",
          "One per shard",
          "One per shared database",
          "One per active customer, with a cap",
        ),
      },
      {
        question: "A good fit when",
        cells: cells(
          "You're starting out",
          "One server is getting full",
          "Customers ask for their own backup",
          "A contract asks for a separate database",
        ),
      },
    ],
  },
  note: "You choose one per deployment, when you open Fabriq. A company that needs its own database can have its own deployment, while everybody else stays on shared tables.",
};

/* each tile shows a command to run, or a few lines of what you'd see */
export const running: {
  title: string;
  tiles: {
    title: string;
    text: string;
    command?: string;
    facts?: Fact[];
  }[];
} = {
  title:
    "Then you have to run it. <span>Hundreds of databases, one team.</span>",
  tiles: [
    {
      title: "Add a customer",
      text: "One command makes the database and its tables. If it crashes halfway, run it again and it picks up where it stopped.",
      command: "fabriq tenant provision acme \\\n  --cluster eu-1",
    },
    {
      title: "Upgrade everyone",
      text: "Fabriq's migrations roll out a few customers at a time and stop if too many fail, so a bad one doesn't reach the whole fleet.",
      command: "fabriq tenant migrate-all \\\n  --batch 8 --max-failures 3",
    },
    {
      title: "Say goodbye",
      text: "Requests stop within about 30 seconds and the data stays put. Fabriq never drops a database, so deleting it is something one of you does on purpose.",
      command: "fabriq tenant suspend acme",
    },
    {
      title: "One database goes down",
      text: "Its customer gets quick errors and nobody else notices. It recovers by itself once the database answers.",
      facts: [
        { name: "acme_db", value: "Down, failing fast", tone: "text-red" },
        { name: "globex_db", value: "Serving", tone: "text-ok" },
        { name: "initech_db", value: "Serving", tone: "text-ok" },
      ],
    },
    {
      title: "Know if a guard ever trips",
      text: "It counts queries built on the raw database handle and refused, on shared and sharded tables. Raw SQL isn't counted, because row-level security already gives it nothing.",
      facts: [
        { name: "<code>fabriq_tenant_hook_trips_total</code>" },
        { name: "Last 90 days", value: "<b>0</b>" },
        { name: "Alert on anything above zero", quiet: true },
      ],
    },
    {
      title: "Decide who runs the admin",
      text: "Plug in your own check and each part of the admin API asks it first. If the check fails to answer, the answer is no.",
      facts: [
        {
          name: "<code>schema.admin</code>",
          value: "Refused",
          tone: "text-red",
        },
        {
          name: "<code>tenants.admin</code>",
          value: "Refused",
          tone: "text-red",
        },
        {
          name: "<code>analytics.read</code>",
          value: "Allowed",
          tone: "text-ok",
        },
      ],
    },
  ],
};

export const further: NextStep[] = [
  {
    title: "Agents and customer data",
    text: "What a prompt can and can't reach",
    href: "/agents",
  },
  {
    title: "Do you need Fabriq?",
    text: "Four questions and an honest answer",
    href: "/compare",
  },
];
