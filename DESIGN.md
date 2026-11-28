---
name: "D²OS Dashboard"
description: "Live cluster monitoring and node/workload operations with ownership movement made legible."
colors:
  primary: "#087f78"
  secondary: "#20b7a4"
  success: "#16865e"
  caution: "#ad741c"
  failure: "#bd514b"
  mineral-canvas: "#f2f1eb"
  mineral-surface: "#fffefa"
  mineral-surface-quiet: "#f6f6f1"
  graphite-rule: "#d9e0de"
  mineral-ink: "#172630"
  mineral-muted: "#657680"
  routing-field: "#0d1b26"
  routing-shell: "#101b25"
  routing-summary: "#10202a"
  routing-text: "#ecf4f2"
  path-mint: "#5ce7ce"
typography:
  headline:
    fontFamily: "Space Grotesk, IBM Plex Sans, sans-serif"
    fontSize: "clamp(17px, 1.7vw, 21px)"
    fontWeight: 600
    letterSpacing: "-0.04em"
  title:
    fontFamily: "Space Grotesk, IBM Plex Sans, sans-serif"
    fontSize: "13px"
    fontWeight: 600
  body:
    fontFamily: "IBM Plex Sans, Segoe UI, sans-serif"
  label:
    fontFamily: "IBM Plex Sans, Segoe UI, sans-serif"
    fontSize: "10px"
    fontWeight: 600
    letterSpacing: ".08em"
  identifier:
    fontFamily: "ui-monospace, Consolas, monospace"
    fontSize: "10px"
rounded:
  sm: "6px"
  md: "8px"
  lg: "13px"
  pill: "999px"
spacing:
  compact: "8px"
  standard: "14px"
  section: "18px"
components:
  button-primary:
    backgroundColor: "{colors.primary}"
    textColor: "#ffffff"
    typography: "{typography.label}"
    rounded: "{rounded.md}"
    padding: "9px 12px"
    height: "38px"
  nav-header:
    backgroundColor: "{colors.routing-shell}"
    textColor: "#f4f8f6"
    padding: "12px 24px"
  summary-strip:
    backgroundColor: "{colors.routing-summary}"
    textColor: "#eef7f4"
    rounded: "12px"
    padding: "12px 18px"
  card-light:
    backgroundColor: "{colors.mineral-surface}"
    textColor: "{colors.mineral-ink}"
    rounded: "{rounded.lg}"
  card-topology:
    backgroundColor: "{colors.routing-field}"
    textColor: "{colors.routing-text}"
    rounded: "{rounded.lg}"
  input-search:
    backgroundColor: "#ffffff"
    textColor: "{colors.mineral-ink}"
    typography: "{typography.body}"
    rounded: "{rounded.md}"
    padding: "6px 6px"
  chip-alive:
    backgroundColor: "#ebf7f0"
    textColor: "{colors.success}"
    rounded: "{rounded.pill}"
---
# Design System: D²OS Dashboard

## Overview

**Creative North Star: "Patchbay Exchange"**

Patchbay Exchange makes workload ownership legible as an exchange between live nodes. A dark routing field gives the topology room to lead, while warm mineral surfaces keep the roster, forms, and event log comfortable to scan. Teal paths and task pulses carry movement; small monospaced identifiers keep system details precise.

This is an operate-and-read dashboard for engineers, operators, developers, and evaluators. Cluster monitoring and management share priority: people should be able to read health and distribution, then submit workloads or manage membership from the same surface. Preserve D²OS terminology and the current node, workload, and API behavior; the interface does not imply physical network hardware.

**Key Characteristics:**

- A mixed light-and-dark palette: warm light operator surfaces around a dark live-routing field.
- Equal visual weight for monitoring and management, and for operator and developer audiences.
- A central topology that shows exact ownership counts and relative load while sampled workload movement explains transfers.
- Compact operational typography, thin rules, and restrained status colors.
- The selected decision image is a visual reference only; no raster artwork is shipped.

**The Shared Desk Rule.** Keep status reading and operational controls within one coherent dashboard so either audience can move between understanding and action.

**Implementation boundary:** This document records the implemented dashboard and supplied review context. API behavior was not independently certified, no node or workload mutation action was exercised during review, and the live cluster was left untouched.

## Colors

Primary teal is the action and active-view color. The brighter secondary mint marks route paths and live workload pulses inside the topology. Success, caution, and failure colors identify node health and event outcomes; always pair these colors with visible status text.

Mineral neutrals carry the roster, forms, and event log. The ink header and summary strip establish the frame, while the deeper routing field is reserved for the topology and its transfer story.

**The Semantic Signal Rule.** Status color reinforces a text label or number; it never carries operational meaning by itself.

## Typography

Space Grotesk gives section and overview headings a compact technical voice. IBM Plex Sans carries supporting copy, forms, and dense operational data. Monospaced text is reserved for identifiers and section markers, not paragraphs.

Use the recorded headline and title roles for hierarchy. Keep node names and workload counts easy to scan, and use tabular numerals for values that change as the cluster refreshes. Google Fonts are imported by the current page; the declared system fallbacks remain available if the remote fonts do not load.

**The Instrument Readout Rule.** Give changing counts and identifiers a stable alignment and clear label so a refresh does not make the dashboard harder to compare.

## Layout

A dark sticky header sits above a compact dark cluster-summary strip. The main workspace is three columns on wide screens: the node roster at left, the topology as the largest center surface, and a right control rail for batch workloads, node addition, and recent events.

At widths up to 1240px, stack the topology first, then the roster, then the control rail. At narrower tablet and phone widths, let controls and event rows wrap without hiding their labels. At 620px and below, show a two-column exact-count node ledger beneath the topology to preserve per-node workload visibility when the SVG ring is constrained.

**The Topology-First Rule.** When the workspace becomes one column, keep the routing story first, followed by the node ledger and operational controls.

## Elevation & Depth

Depth is mostly tonal: pale panels, thin graphite dividers, and soft ambient shadows separate operational surfaces. The topology is the deliberate exception: its deep ink field and illuminated mint paths distinguish live routing without turning every panel into a dark card.

Keep the header and summary strip visually connected, and keep the topology contained within its own dark surface. Avoid heavy glass effects or repeated glow treatments across the light control panels.

**The Quiet Frame Rule.** Reserve stronger contrast and glow for live routing signals; keep surrounding panels calm enough for long operational scans.

## Shapes

Cards use softly rounded corners, with tighter corners on controls and node actions. Status indicators may use pill shapes; text fields and segmented choices retain clear borders and visible focus rings. Thin rules divide data rows rather than boxing each value into a separate tile.

The extracted corner and spacing steps in the frontmatter are reusable measures observed in the dashboard CSS, not a separate runtime theme file.

## Components

- **Header and cluster summary:** The sticky ink header contains product identity, section links, connection state, and refresh controls. The summary strip reports known nodes, active nodes, workload totals, and refresh cadence.
- **Node roster:** A light table provides search, status filtering, health, task counts, load/phi indicators, and node actions. Preserve the existing add, remove, sync, and rejoin controls and their current constraints.
- **Workload topology:** The dark SVG ring is the focal surface. It shows active nodes, exact per-node workload counts, relative-load arcs, and animated ownership transfers. The Topology/Table switch uses the same live counts. A pause control and the system reduced-motion preference both stop motion.
- **Mobile node ledger:** On small screens, show exact per-node counts and a relative-load meter below the SVG. Keep this ledger in sync with the same data as the table and topology.
- **Batch workload panel:** Common quantity presets sit beside the custom quantity control. Submission progress and result feedback stay within the composer.
- **Node controls and recent events:** The control rail keeps node addition beside the event log. The event filter narrows the existing event stream to workload or node changes.

The dashboard reads cluster membership, event history, and task ownership from the existing HTTP API and refreshes the displayed data on its existing three-second cadence. The topology and table are drawn from the same latest cluster and task data. Node and workload controls remain connected to their existing API paths; this design record makes no claim that those paths were independently certified.

**The Ownership Proof Rule.** Keep exact counts visible alongside animated samples, and derive the topology, table, and mobile ledger from the same current ownership data.

**The Motion With Consent Rule.** Make motion pausable, respect reduced-motion preferences, and keep static counts and labels available when animation is stopped.

## Do's and Don'ts

### Do:

- Keep current API-backed cluster, event, and task information as the visual source of truth.
- Keep exact per-node workload counts distinct from animated sample pulses.
- Preserve the dark routing field inside the light operator workspace.
- Keep accessible labels, keyboard focus, pause controls, and reduced-motion behavior.

### Don't:

- Invent counts, node health, ownership, or event outcomes for visual emphasis.
- Treat animated samples as a substitute for exact workload counts.
- Turn the selected decision PNG into a shipped raster asset.
- Suggest physical networking hardware or replace the mixed palette with a uniform dark-card stack.
- Present this documentation as API certification or as evidence that node or workload mutation actions were exercised.


