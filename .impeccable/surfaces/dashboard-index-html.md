---
version: 1
slug: "dashboard-index-html"
primary_target: "dashboard/index.html"
related_targets: []
---

# D²OS dashboard surface brief

- Mode: operate and read. Both operators/evaluators and developers use the page to understand cluster health and workloads, then manage nodes and submit batches.
- Task and proof: inspect live membership, health, task counts, ownership, events, and visible workload movement from the existing API; preserve all current controls and API behavior.
- Scope: replace the dashboard’s visual world and composition in `dashboard/index.html`; no backend or API changes are part of the redesign.
- Unresolved decisions: none. The user selected the Patchbay Exchange mockup and approved building it.

## Direction contract

THESIS: Make workload ownership and movement legible as an automatic exchange between live nodes; refuse the category-default stack of unrelated dark cards that hides the topology.

OWN-WORLD: Patchbay Exchange uses a deep ink routing field with crisp teal paths and white task pulses, surrounded by warm mineral operator surfaces, thin graphite rules, small monospaced identifiers, and restrained green/amber/coral status accents. Literal D²OS terms remain on every panel; no physical network hardware is implied.

STORY: The operator first reads cluster totals and connection state, scans node health and workload counts, watches sampled tasks route across the active ring, then submits a batch or changes membership and sees progress and resulting events.

FIRST VIEWPORT: A compact dark sticky header sits above a narrow cluster summary strip. Below it, a three-column workspace places the searchable node roster at left, the dark animated topology as the largest center panel, and a right rail for batch submission, add-node controls, and recent events. On narrower screens the topology leads, then roster and controls stack in one column.

FORM: Patchbay Exchange, the top grounded candidate (position 1) from the seven visual systems. Direction seed `aa191f47`; the user locked the Patchbay Exchange decision comp `.impeccable/mocks/decision/model-pick.png`, which is the implementation reference.

FINISH: unreviewed and undocumented is unfinished; this build ends with the finish review, the verdict, DESIGN.md, and every shipping raster carrying its provenance
