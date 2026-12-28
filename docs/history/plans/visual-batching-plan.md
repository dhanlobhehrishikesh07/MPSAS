> **Document status: History.** See the [register](../../governance/DOCUMENT_REGISTER.md).

# MPSAS Codebase — Visual Auditing Plan (Diagram Layer)

**Revision 4 — factory-precision rulebook, full restart.** Supersedes Revision 3's node format.
Everything still lives in **one file, one page, forever**, built up **one batch at a time, one
batch per turn**. What's new in this revision: every function's inputs/outputs are exhaustively
labeled (not just the interesting ones), module-level global state is pulled into its own
visually distinct panel instead of being folded into function nodes, every read/write of a
global is a direction-correct labeled edge, nested-function containment is drawn as an explicit
edge (not just a text tag), and indirect data-influence (one function's output shaping another's
behavior without a direct call) is drawn as its own dotted relationship. Nothing about "what
counts as a connection" is left implicit anymore.

**Builds on:** `MPSAS_ANALYSIS_BATCHING_PLAN.md` + `MPSAS_AUDIT_CHECKLIST.md` + the `Functions`
sheet of `MPSAS_functions_list.xlsx` (text audit — now 785/785 complete, per
`MPSAS_Certificate_of_Audit_Completion.pdf`).

**Goal:** turn the already-written text analysis (Logic / Edge Cases-Bugs-Risks / Connections)
into one growing Mermaid flowchart — a visual map of the whole codebase, function by function —
that imports into draw.io in a single paste and renders on one page.

---

## The hard rules (non-negotiable, set by the person running this audit)

1. **One single file.** Not one file per batch, not one file per track. Every batch's diagram
   gets appended into the same file. There is exactly one `.mmd` deliverable for the whole
   project, and it keeps growing as more batches are drawn.
2. **One single page / one single import.** The whole file is pasted into draw.io's
   **Extras → Edit Diagram → format: Mermaid** box in one paste, one time, and renders as one
   canvas. No splitting into multiple draw.io pages or multiple files, even if the diagram gets
   very large — if we ever hit a real technical wall (an importer failure at some node count),
   that gets reported honestly with the actual error, not pre-emptively worked around by
   splitting.
3. **Grouping is internal layout only, not a way to break the file apart.** Related functions
   (by real call-graph cohesion, not alphabetical file order) sit inside a `subgraph` block so
   that zooming into one area of the canvas shows a clean, coherent region instead of a random
   fragment of a tangle — draw.io's auto-layout has no idea what's "related" unless subgraphs
   tell it. Subgraphs are a readability aid within the one page, never a split.
4. **Every real connection must be a visible edge** — including connections between functions
   analyzed in different batches. When a function's real caller/callee turns out to already be
   in the diagram (from an earlier batch), that gets wired as a real edge, not left as a vague
   "external" placeholder. Placeholder/"external" stub nodes are used ONLY for genuinely
   not-yet-analyzed files — and even those get consolidated to one stub node per external file,
   never duplicated under different names across batches.
5. **Nothing gets summarized away.** A diagram node carries a one-line gist + file:line + a ⚠
   flag if risky. The full unabridged Logic / Edge Cases-Bugs-Risks / Connections text for every
   function stays in a legend table in a companion `.md` file, split by batch for readability,
   so the complete depth of the xlsx is always one scroll away from the diagram.

## Why grouped, not flat

A flowchart with hundreds of nodes and no internal structure doesn't get more readable by
zooming — the auto-layout engine places nodes purely by graph connectivity, so two related
functions can land on opposite sides of the canvas with their edge crossing diagonally through
everything else. Subgraphs fix this: they tell the layout "these belong together," so zooming
into a cluster shows you that cluster, cleanly, rather than an arbitrary slice of spaghetti.
This is a graph-drawing readability problem, not a file-count problem — which is why the fix is
internal grouping, not splitting the deliverable.

## Batching rule (how a text-audit batch becomes diagram clusters)

Text-audit batches (A1, A2, A3…) are sized 10–35 functions — right for reading one at a time,
too big for one readable diagram section. Each batch is split into clusters by **real call-graph
cohesion first, file second**:

- Cap ~10 functions per cluster (hard ceiling ~12).
- If one file's functions actually split into two unrelated jobs (e.g. `apply_ops.py`'s "pool
  sizing" vs. "the download pipeline"), that's two clusters, not one — cohesion beats file
  boundaries.
- Each cluster becomes one `subgraph [...]` block, labeled with its source batch (e.g.
  `"A1 · apply_ops.py — pool sizing & file ops"`) so the batch origin stays traceable at a
  glance.
- A batch's cluster count varies — A1 needed 4, A2 needed 6, A3 needed 4, A4 needed 4 — decided
  by its actual call graph, not fixed in advance.

## Format

**Mermaid `flowchart TD`**, because it's plain text I can generate reliably and draw.io converts
it straight into fully editable native shapes (not a static image) via its Mermaid importer —
far more efficient than hand-placing XML node coordinates.

**Node template (every function, no exceptions):**
```
ID["<b>function_name(params)</b><br/>file:line<br/>────────<br/>IN: param: type, ...<br/>OUT: type — meaning<br/>────────<br/>⚠ risk flag if applicable"]
```
- **IN** lists every parameter with its type (or `(none)`); **OUT** states the return type and
  what it means, or `None — side effect: ...` for a function whose job is a side effect rather
  than a return value. These are never skipped, even for a trivial function — "clearly labeled
  input and output" is a hard requirement, not a nice-to-have.
- The `────────` divider lines are a readability device: they visually separate the
  signature/location block from the IN/OUT block from the risk-flag block *inside* one node, so
  a dense label doesn't read as one run-on wall of text.
- A class method additionally gets a `CLASS: ClassName` line (introduced once a batch with real
  classes — Gate, IndexedDict — is drawn).
- A nested function is marked `[nested]` in its name and its IN describes what it receives via
  closure vs. real parameters, since nested functions often read enclosing-scope variables
  rather than taking them as arguments.

**Edges** (`-->`) carry a label describing what's actually passed or what triggers the call where
that's meaningful (`-- "file_uuid" -->`), not just a bare arrow — so the connection says *what
flows*, not only *that something flows*. Dotted edges (`-. "label" .->`) mark indirect,
conditional, or rare relationships. Edge labels are plain text in quotes, never mixed arrow
styles (a known syntax trap — solid-start `--` combined with a dotted-end `-.->` is invalid
Mermaid and will hard-fail the importer — caught and fixed once already, now checked for on
every batch).

**Subgraph** (`subgraph ID["label"] ... end`) = one cohesion cluster, as described above.

**Cross-batch edges** live in their own clearly-commented section near the end of the file, so
it's obvious at a glance which connections span batches versus which are internal to one
cluster.

**External stubs** (for files not yet drawn) live in their own commented section too, one node
per external file, all its call-site edges attached to that single node with distinct labels.

## Known renderer limit: no subgraph may have bidirectional edges with another

**Rule, learned the hard way:** a `subgraph` in Mermaid is a dagre "cluster" for layout purposes,
and dagre's cluster-layout algorithm cannot handle a cycle BETWEEN two clusters — even when
there is no cycle between the individual nodes inside them. If subgraph X has an edge into
subgraph Y, AND subgraph Y has a separate edge back into subgraph X, the renderer crashes with
`Cannot set properties of undefined (setting 'order')`. This is a dagre/Mermaid engine
limitation, not a syntax mistake — it will not show up in a "balanced subgraph/end, no mixed
arrows, every edge resolves" check, because the file is syntactically valid; it only fails at
layout time.

This bit the original Global State panel directly: functions both READ FROM and WRITE TO global
state, so wrapping globals in their own `subgraph` created exactly this bidirectional-cluster
pattern against every function subgraph that touched a global. **Fix:** global/module-level
state nodes are declared first in the file (so they still render at the top) and still use the
distinct subroutine shape + gold color — but are NOT wrapped in a `subgraph...end` block. No
subgraph boundary, no cluster, no cycle risk, same visual distinctiveness.

**Going forward, every batch's sanity check must include a cluster-cycle check**, not just the
syntax checks already in place: for every pair of subgraphs, confirm edges exist in at most ONE
direction between them (A→B is fine, B→A is fine, both together is not). If cohesion genuinely
requires two clusters to reference each other both ways, at least one of those edges needs to
either route through an intermediate ungrouped node or that pair of clusters should be merged
into one subgraph instead.

## Global / module-level state — shown separately, never folded into a function node

Any module-level variable, constant, or shared object (a pool, a set, a lock, a dict used as
shared state, a config constant) gets its OWN node, in its OWN subgraph, placed **first in the
file** (renders at the top of the canvas) so it reads as a distinct "global state panel" rather
than being scattered among — or hidden inside — the functions that touch it.

- **Shape:** global/shared-state nodes use the subroutine shape `ID[["label"]]` (double-border
  rectangle) — visually distinct from a plain function's single-border rectangle at a glance,
  no label-reading required to tell them apart.
- **Color:** its own `classDef` (amber/gold), distinct from the risky/clean/infra/external
  colors already in use.
- **Every function that touches a global gets a direction-correct edge, never a bare one:**
  - **Reads it:** `Global --"reads: what"--> Function` (data flows OUT of the global INTO the
    function — arrow points at the reader).
  - **Writes/mutates it:** `Function --"writes: what"--> Global` (data flows OUT of the function
    INTO the global — arrow points at the global).
  - **Both:** both edges are drawn, one each direction, rather than one ambiguous bidirectional
    edge — this makes a read-then-write pattern as explicit as two separate arrows, not an
    arrow-style guess.
  - A function **submitting work to a shared pool** (e.g. a thread pool) gets its own verb —
    `Function --"submits task"--> Pool` followed by `Pool --"executes on worker thread"--> Callee`
    — because this is neither a plain read nor a plain write, it's a dispatch, and collapsing it
    into "calls" would hide that the two functions don't run on the same thread.
- Arrow **direction always matches the real direction data moves**, not just "A relates to B" —
  this applies everywhere in the diagram, not only for globals: if A's output becomes B's input,
  the arrow points A→B; if B pulls a value out of A (a read), the arrow points A→B as well
  (A is the source the data flows from) but is labeled "reads" rather than "passes" so the two
  relationships (A hands B something directly vs. B reaches into A to get something) stay
  visually distinguishable even though both arrows point the same way.

## Hierarchy — class → method, function → nested function, drawn, not just labeled

- A **class** (once a batch with real classes is drawn — e.g. `Gate`, `IndexedDict`) becomes its
  own subgraph per class, with every method inside it — but per the cluster-cycle rule above,
  check before building it that the class's methods don't both call out to, and get called from,
  some other already-drawn subgraph; if they do, that specific cross-link gets drawn as an edge
  to/from an ungrouped node instead of creating a second bidirectional cluster pair. A method's
  node additionally states
  `CLASS: ClassName` so the ownership is readable even if someone copies one node out of context.
- A **nested function** (already marked `[nested]` in its name) now ALSO gets an explicit
  containment edge from its outer function: `Outer -. "defines (nested scope)" .-> Inner` — so
  the nesting relationship is a drawn fact, not only a text annotation that could be missed.
- This keeps the hierarchy legible at every level: module → class → method, and
  module-level-function → nested-function, both represented the same way (containment edge),
  not two different conventions for the same underlying idea.

## Indirect data influence — drawn even without a direct call

When one function's output shapes another function's behavior WITHOUT a direct call between them
(e.g. a computed ceiling value feeding into a different derivation as an input, or a
pre-allocated size constraining a downstream loop's bounds), that gets its own dotted edge,
labeled with what's actually being influenced and how — distinct from a direct call edge (solid)
and distinct from a global-state read/write (also solid, but to/from a global node). Three edge
treatments total, each meaning something specific:
- **Solid, function→function:** a direct call, carrying real arguments/return values.
- **Solid, function↔global:** a read or write of shared state, direction as above.
- **Dotted, function⇢function:** an indirect influence — no call, but real data dependency.

**Visual spacing / legibility:**
- A `%%{init: {'flowchart': {'nodeSpacing': 55, 'rankSpacing': 85, ...}}}%%` directive at the top
  of the file widens the gaps Mermaid's own layout leaves between nodes and between ranks, so the
  diagram doesn't render as a cramped block even before any manual rearranging in draw.io.
- A `classDef`/`class` block color-codes every node by category (risky / clean / infra / external
  stub) so risk-flagged functions are visually obvious at a glance across the whole canvas, not
  only readable by zooming into each label individually.
- After import, draw.io's own **Arrange → Layout → Horizontal Tree** auto-spacing is still the
  right follow-up step for large sections — the init directive and color-coding make the diagram
  legible at the text/content level; draw.io's layout engine still does the actual 2D placement.

## Companion legend tables

One `.md` file per text-audit batch (`MPSAS_VISUAL_BATCH_A1.md`, `..._A2.md`, etc.), each with a
table per cluster: Function · File:Line · Logic · Edge Cases/Bugs/Risks · Connections — the full
text from the xlsx, verbatim, not paraphrased down. These don't need to merge into one file the
way the diagram does; they're reference material, read independently of the diagram.

## Progress tracking

`MPSAS_VISUAL_AUDIT_CHECKLIST.md` — same batch-by-batch table as the text audit's own checklist,
one level down (diagrams instead of text), updated every time a batch gets appended into the
single diagram file.

## Why batch-by-batch, one turn at a time

The text audit itself was done this way for a reason — pausing and resuming cleanly between
batches, with the xlsx + checklist as the handoff record, so no session has to hold the entire
785-function audit in its head at once. The diagram layer needs the same discipline: a 785-node
diagram, built in a single pass, risks running into the same kind of working-session limits the
text audit was explicitly structured to avoid. So from this restart onward, **one text-audit
batch's worth of diagram work gets done per turn**, appended to the single master file, checklist
updated immediately after, exactly parallel to how `MPSAS_AUDIT_CHECKLIST.md` tracked the text
audit batch-by-batch.

## Current status (at time of writing)

- **Text audit:** 785/785 functions complete (per `MPSAS_Certificate_of_Audit_Completion.pdf`),
  all 29 batches across tracks A–E. This does not need to be redone.
- **Visual audit:** **34/785** (batch A1) — rebuilt a second time under this revision's explicit
  IN/OUT node template, divider-line formatting, data-labeled edges, spacing directive, and
  risk/clean/infra/external color-coding. The legend `.md` files (`MPSAS_VISUAL_BATCH_A1.md`
  etc.) are unchanged — their text content was always correct, only the diagram's node format
  was upgraded.
- **The single master diagram file** (`MPSAS_VISUAL_MASTER.mmd`) exists, containing batch A1.
  It grows from here, one batch per turn, never split, every future node following this same
  IN/OUT/divider/color-coding template.

## Workflow for every batch (starting fresh at A1)

1. Pull that batch's rows (file, function, type, line, Logic, Risks, Connections) from the xlsx.
2. Group into clusters by real call cohesion (not file order), cap ~10 nodes each.
3. Write the new `subgraph` block(s), append to the END of the existing single `.mmd` file —
   never create a new file.
4. Check every node this batch adds against every "external stub" edge already in the file — if
   a stub was pointing at a function that's now real (in this new batch), rewire it to the real
   node and delete the now-unneeded piece of the stub.
5. Check the new batch's own functions for calls into any EARLIER batch's real nodes — wire
   those as real edges too, in both directions.
6. Run a syntax sanity check (balanced `subgraph`/`end`, no mixed arrow styles, every edge
   reference resolves to a declared node) before delivering.
7. Write/extend the matching `MPSAS_VISUAL_BATCH_XX.md` legend table.
8. Update the checklist.
