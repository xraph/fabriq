import type { Hero, NextStep } from "@/components/site/blocks";
import { type Comparison, no, partly, yes } from "@/components/site/comparison";
import { type PageFrame, site } from "./site";

const text =
  "Search, graph, vectors, events and live queries, all on the database you already back up. There's no Redis to run and no cluster to look after.";

export const frame: PageFrame = {
  meta: { title: "Fabriq on Postgres", description: text },
  palette: {
    dyes: ["woad", "indigo", "linen"],
    glow: { horizon: "#cfe0da", middle: "#2f6470" },
  },
  closing: {
    title:
      "You already have the database.<span>See what else it can do.</span>",
  },
};

export const hero: Hero = {
  title: "One Postgres does the lot.",
  text,
  upcoming: true,
  actions: [site.start, { label: "Read the limits", href: "#limits" }],
  caption:
    "The graph SQL is real output, laid out to read. Its tenant, graph and label filters are left out here, and the link name is passed as a parameter.",
};

/* the Go you write, beside the SQL it turns into */
export const capabilities = {
  label: "Capability",
  goHeading: "You write",
  sqlHeading: "Postgres runs",
  starts: 1,
  list: [
    {
      name: "Search",
      go: `var hits []map[string]any
err := f.<b>Search</b>().Search(ctx, query.SearchQuery{
    Entity: "ticket",
    Query:  "charged twice",
}, &hits)`,
      sql: `SELECT doc::text,
  ts_rank_cd(search_vec,
    <b>websearch_to_tsquery</b>($1, $2)) AS rank
FROM fabriq_pg_search_docs
WHERE tenant_id = $3
  AND target_index = $4
  ...`,
      note: "Row-level security applies to this table too, so one customer never turns up in another's results.",
    },
    {
      name: "Graph",
      go: `cypher := \`MATCH (c:Customer {id: $id})
  <-[:RAISED_BY]-(t:Ticket) RETURN t.id\`

err := f.<b>Graph</b>().TraverseAndHydrate(
    ctx, cypher, params, &tickets)`,
      sql: `SELECT t.node_id
FROM fabriq_pg_graph_nodes c
JOIN <b>fabriq_pg_graph_edges</b> e
  ON e.to_id = c.node_id
 AND e.rel_type = 'RAISED_BY'
JOIN fabriq_pg_graph_nodes t
  ON t.node_id = e.from_id
WHERE c.node_id = $5`,
      note: "Cypher that Postgres can't do, like counting, comes back as an error. Watch ORDER BY though: it sorts numbers as text, so 10 comes before 9.",
    },
    {
      name: "Vectors",
      go: `hits, err := tk.<b>Recall</b>(ctx, agent.RecallRequest{
    Query:    "angry about a double charge",
    Budget:   4000,
    Entities: []string{"ticket"},
})`,
      sql: `SELECT id,
  1 - (embedding <b><=></b> $1::vector) AS score
FROM fabriq_embeddings
...
ORDER BY embedding <=> $1::vector ASC`,
      note: "Recall mixes this with search and trims the result to your token budget. On Postgres alone it leaves the graph out when several rows match, and adds a warning.",
    },
    {
      name: "Events",
      go: `res, err := f.<b>Exec</b>(ctx, command.Command{
    Entity:  "ticket",
    Op:      command.OpUpdate,
    AggID:   id,
    Payload: ticket,
})`,
      sql: `<i>-- the worker, after your row commits</i>
INSERT INTO <b>fabriq_pg_streams</b>
  (channel, tenant_id, event_id, envelope)
VALUES ($1, $2, $3, $4::jsonb)
RETURNING seq;

SELECT <b>pg_notify</b>($1, $2);`,
      note: "The worker keeps its place in fabriq_pg_consumer_offsets, so a restart carries on where it stopped.",
    },
  ],
};

export const laptop = {
  title: "Try it on your laptop. <span>It takes a connection string.</span>",
  text: [
    "Point <code>fabriq dev</code> at a Postgres you can throw away. You'll want pgvector for vectors and PostGIS if you look things up by location, but it starts without either. Install them before the first run, because that's when their tables get made. It creates Fabriq's own tables, starts the worker and serves the admin API on port 8081, so you can look at rows, search and the graph before you write any Go.",
    "Out of the box it registers a few example entities. Pass <code>--domain-pack none</code> and you can define your own through the API while it's running.",
  ],
  tables: [
    {
      names: ["fabriq_pg_search_docs"],
      title: "Search",
      text: "Built-in full-text search with ranking and filters, using Postgres's English dictionary.",
    },
    {
      names: ["fabriq_pg_graph_nodes", "fabriq_pg_graph_edges"],
      title: "Graph",
      text: "Simple read-only Cypher, turned into joins. Each query follows one kind of link, and it can follow it several steps deep.",
    },
    {
      names: ["fabriq_embeddings"],
      title: "Vectors",
      text: "pgvector, which is what Fabriq uses in every setup. You bring the model that makes the embeddings.",
    },
    {
      names: ["fabriq_pg_streams"],
      title: "Events and live queries",
      text: "An ordinary table. LISTEN and NOTIFY wake the workers, so nobody waits for the next poll.",
    },
  ],
};

export const outgrow = {
  title:
    "<span>You'll know when a table isn't enough.</span> Then you move that one piece.",
  search: {
    title: "Search to Elasticsearch",
    text: "Move when you need analyzers for more languages, or when search traffic starts slowing your writes. OpenSearch works too.",
    code: `<i># config.yaml</i>
postgres:
  dsn: postgres://db/app
  native_fallback: true
<b>elasticsearch:
  addrs: [https://es:9200]</b>`,
  },
  graph: {
    title: "Graph to FalkorDB",
    text: "Move when your questions outgrow a simple match, like counting along the way. Postgres refuses the second one below, so you find out in development.",
    code: `<i>-- fine on Postgres</i>
MATCH (c:Customer {id: $id})-[:OWNS*1..2]->(n)
RETURN n.id LIMIT 25

<i>-- needs FalkorDB</i>
MATCH (c:Customer)<-[:RAISED_BY]-(t:Ticket)
RETURN c.id, <b>count(t)</b>`,
  },
  swap: {
    id: "swap",
    title: "Swapping one in",
    text: [
      "Add the engine to your config, then fill it from Postgres. The first time it starts out empty, so pick a quiet hour. Any rebuild after that happens next to the copy people are using, and reads move over when the new one is ready. Your handlers don't change.",
      "Entities you define at runtime can use the command instead: <code>fabriq rebuild</code> with a <code>--tenant</code>, a <code>--projection</code> and the engine's address.",
    ],
    code: `rb, err := stores.<b>SearchRebuilder</b>(reg)
if err != nil {
    return err
}
for _, id := range tenants {
    if _, _, err := rb.<b>Rebuild</b>(ctx, id); err != nil {
        return err
    }
}`,
  },
};

export const limits: { title: string; table: Comparison } = {
  title: "What you give up. <span>Better to know now.</span>",
  table: {
    corner: "Capability",
    heads: ["Postgres only", "With dedicated engines"],
    rows: [
      {
        question: "How your data is split",
        cells: [
          no("One database. No shards, and no schema or database per customer"),
          yes("All four isolation levels"),
        ],
      },
      {
        question: "Search",
        cells: [
          partly("English dictionary only"),
          yes("Whatever analyzers you set up in Elasticsearch or OpenSearch"),
        ],
      },
      {
        question: "Graph queries",
        cells: [
          partly(
            "Read-only, with one link per MATCH and up to 16 hops. No counting, IN, NOT or CONTAINS",
          ),
          yes("Everything FalkorDB supports, including counting and grouping"),
        ],
      },
      {
        question: "Live queries",
        cells: [
          partly(
            "Inside your Go service. The gateway that serves browsers and Python needs Redis",
          ),
          yes("In Go, and through the gateway to browsers and Python"),
        ],
      },
      {
        question: "Extensions",
        cells: [
          partly(
            "pgvector for vectors and PostGIS for locations, if you use them. TimescaleDB is optional",
          ),
          partly("The same for Postgres"),
        ],
      },
      {
        question: "Load",
        cells: [
          partly("Search, graph and events share a server with your writes"),
          yes("Each one scales by itself"),
        ],
      },
      {
        question: "What you run",
        cells: [
          yes("Your app, a worker and Postgres"),
          partly("Those, plus Redis and each engine you add"),
        ],
      },
    ],
  },
};

export const further: NextStep[] = [
  {
    title: "How a write gets around",
    text: "From your handler to an open screen",
    href: "/how-it-works",
  },
  {
    title: "What else is in the release",
    text: "Dry runs, safe retries and a Python client",
    href: "/whats-next",
  },
];
