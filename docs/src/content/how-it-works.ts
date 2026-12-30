import type { Hero, NextStep } from "@/components/site/blocks";
import { type PageFrame, site } from "./site";

const text =
  "Your handler saves a row to Postgres. Search, the graph and the screens people have open catch up from there, and you don't write the code that keeps them in step.";

export const frame: PageFrame = {
  meta: { title: "How Fabriq works", description: text },
  palette: {
    dyes: ["indigo", "ochre", "madder"],
    glow: { horizon: "#c3cfe6", middle: "#35507f" },
  },
  closing: {
    title: "Follow your own write.<span>One entity is enough to see it.</span>",
  },
};

export const hero: Hero = {
  title: "One save. Every copy follows.",
  text,
  actions: [site.start, site.readDocs],
  caption: site.simulated,
};

/* open tickets, most urgent first; a lower `rank` is more urgent */
export const liveQuery = {
  title: "Open tickets, most urgent first",
  aside: "Live query, top 4",
  label: "Open tickets",
  shown: 4,
  tickets: [
    { id: "1042", title: "Charged twice", customer: "Northwind" },
    { id: "1031", title: "Locked out after reset", customer: "Contoso" },
    { id: "1041", title: "Can't add an admin", customer: "Alpine Foods" },
    { id: "1027", title: "Refund not showing yet", customer: "Alpine Foods" },
    {
      id: "1039",
      title: "Export is missing rows",
      customer: "Lakeside Clinic",
    },
    {
      id: "1036",
      title: "Invoice went to the wrong inbox",
      customer: "Contoso",
    },
    { id: "1022", title: "Two receipts, one order", customer: "Contoso" },
    { id: "1019", title: "Wrong VAT number", customer: "Northwind" },
  ],
  /* new tickets take these in turn, starting with number 1043 */
  nextId: 1043,
  newTickets: [
    { title: "Card declined at checkout", customer: "Northwind" },
    { title: "Whole team logged out", customer: "Contoso" },
    { title: "Paid but still locked", customer: "Alpine Foods" },
  ],
  renamed: " (urgent)",
  row: "{id}, {customer}",
  solve: "Solve",
  solveLabel: "Solve ticket {id}",
  add: "New urgent ticket",
  rename: "Rename a ticket",
  sent: "What the server sent this screen",
  deltas: {
    snapshot: "<b>snapshot</b> 4 rows",
    enter: "<b>enter</b> ticket {id}, place {place}",
    leave: "<b>leave</b> ticket {id}",
    update: "<b>update</b> ticket {id}, new title",
  },
};

export const versionGate = {
  title: "Search, ticket 1042",
  holds: "Holds v{version}",
  starts: 25,
  events: [
    { version: 24, label: "Send v24 late" },
    { version: 25, label: "Send v25 again" },
    { version: 26, label: "Send v26" },
  ],
  idle: "Pick an event to deliver.",
  applied: {
    lead: "Applied v{version}.",
    text: "Search now holds v{version}.",
  },
  skipped: {
    lead: "Skipped v{version}.",
    text: "Search already holds v{held}, so nothing changed.",
  },
};

export const steps = {
  title:
    "Follow one write. <span>It starts in your handler and ends on somebody's screen.</span>",
  call: {
    title: "You make one call",
    text: "Name the entity, say what to do and pass the version you read. Fabriq sets the tenant and the new version itself, so nobody can fake them in a request body.",
    code: `v := ticket.Version

res, err := f.<b>Exec</b>(ctx, command.Command{
    Entity:          "ticket",
    Op:              command.OpUpdate,
    AggID:           ticket.ID,
    Payload:         ticket,
    ExpectedVersion: &v,
})`,
  },
  commit: {
    title: "Postgres commits two rows together",
    text: "The ticket goes in its table and an event goes in the outbox, in one transaction. If the pod dies halfway you get neither, and your user sees an error they can retry.",
    begin: "BEGIN",
    rows: [
      { table: "tickets", row: "1042, version 25, solved" },
      { table: "fabriq_outbox", row: "ticket.updated, version 25" },
    ],
    commit: "COMMIT",
  },
  publish: {
    title: "One worker publishes the event",
    text: "You can run as many workers as you like. They elect a leader to read the outbox in order, and when it goes away another one takes over. The events travel over Redis Streams today, or through Postgres from the next release.",
    workers: [
      { name: "worker-1", state: "Publishing", leads: true },
      { name: "worker-2", state: "Ready to take over", leads: false },
      { name: "worker-3", state: "Ready to take over", leads: false },
    ],
  },
  gate: {
    title: "Each copy takes it once",
    text: "An event can arrive twice, or late. Every document and graph node remembers the version it holds and skips anything that isn't newer. Try sending it an old one.",
  },
  screens: {
    title: "Open screens get the difference",
    text: "A screen subscribes to a query and gets the rows once. After that it's told what changed: a row came in, left, moved or was edited. The list at the top of this page does the same thing.",
    code: `snap, deltas, handle, err := f.<b>LiveQuery</b>(ctx,
    livequery.LiveQuery{
        Entity: "ticket",
        Where:  query.Where{query.Eq("status", "open")},
        Sort:   []livequery.SortKey{{Column: "priority"}},
        Limit:  4,
    })
defer handle.Close()`,
  },
  wait: {
    title: "Need it straight away? Wait for it",
    text: "Copies usually trail by a moment. When the next page has to include what you just saved, wait for that version to arrive and set a deadline on the context.",
    code: `err := f.<b>WaitForProjection</b>(ctx, "search",
    "ticket", res.AggID, res.Version)

if errors.Is(err, fabriq.ErrProjectionLag) {
    <i>// your deadline came first</i>
}`,
  },
};

export const trouble = {
  title:
    "<span>Then something goes wrong,</span> because something always does.",
  conflict: {
    title: "Two people save the same ticket",
    text: "They both opened version 24. The first one to save wins, and the second gets an error you can turn into a friendly message.",
  },
  stopped: {
    title: "The worker stops for an hour",
    text: "Your app keeps saving. The events wait in Postgres, and the next worker to start carries on from the first one that wasn't sent.",
    bars: [
      { label: "Saved", count: 312, share: 100, tone: "ok" },
      { label: "Sent", count: 144, share: 46, tone: "gold" },
    ],
    note: "168 waiting. Set an alert for a worker that stops reporting, since the worker is what publishes <code>fabriq_outbox_backlog</code>.",
  },
  drift: {
    title: "A copy drifts from Postgres",
    text: [
      "Say somebody restores an old search snapshot. The worker compares versions on a schedule and finds rows that are missing, out of date, or deleted from Postgres but still in search. It fixes them by sending the event again, down the same path as any other write. It only looks at versions, so if a document was edited by hand you'll need a rebuild to put it right.",
    ],
    code: `forgeext.New(reg,
    forgeext.WithWorker(true),
    forgeext.<b>WithReconcileInterval</b>(5*time.Minute),
)`,
  },
};

export const conflict = {
  read: 24,
  editors: [
    { name: "Jo", heading: "Jo, editing v24", save: "Save as Solved" },
    { name: "Mika", heading: "Mika, editing v24", save: "Save as Waiting" },
  ],
  saved: "Saved as v25.",
  refused: "fabriq: version conflict on ticket/1042: expected 24, actual 25",
  before: "Ticket 1042 is at v24",
  after: "Ticket 1042 is at v25, saved by {name}",
  reset: "Start over",
};

export const further: NextStep[] = [
  {
    title: "Run it on one Postgres",
    text: "No Redis, Elasticsearch or graph database",
    href: "/postgres",
  },
  {
    title: "Keep customers apart",
    text: "What stops a query crossing over",
    href: "/enterprise",
  },
];
