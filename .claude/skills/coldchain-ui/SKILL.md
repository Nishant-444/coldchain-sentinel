---
name: coldchain-ui
description: Use before changing the ColdChain Sentinel dashboard (scripts/cold_chain/static/). The house style for its UI, so it reads like a dispatch tool a team built and uses daily, not a generated showcase page.
---

# ColdChain UI house style

The dashboard is a working screen for a dispatcher on a shift. Every element answers "which truck needs me, and what do I tell the driver?" If an element doesn't help with that, cut it.

## Look

- Light theme. Page `#eef1f4`, panels `#ffffff`, text `#1b2329`, secondary text `#5b6770`, rules `#d5dbe0`.
- System font only (`"Segoe UI", system-ui, sans-serif`), weights 400 and 600, sizes 13 / 14 / 16 / 20 px. Use `font-variant-numeric: tabular-nums` for numbers.
- Corners 4 px. No shadows, gradients, glows, emoji, or decorative icons.
- Status colours are fixed. Use them only for status, never for decoration:
  healthy `#1e8a52`, door open `#2f7fb8`, early warning `#b7791f`, breach `#c8382b`, compromised `#7b3fb0`.
- Show status as a small colour square and the word. Don't use pill badges on every row.
- No motion, except what responds to a click.

## Structure

- No row of KPI tiles. Put the headline numbers in one plain sentence at the top.
- Use real tables for tabular data (the fleet). Separate list items with rules, not with cards or coloured left borders.
- Each item gets one line per fact. Put long text (the agent's reasoning) behind a `<details>` toggle.
- The map is drawn locally in SVG. Don't use tile servers, map keys, or attribution lines.
- The "How it works" page stays short: what it does, the four steps, what each status and action means, and how to run it.

## Words

- Sentence case everywhere. No all-caps labels, no `A · B · C` chains, no arrows appended to links.
- Use plain words, not system codes: "Send a backup truck", not `DISPATCH_BACKUP_TRUCK`.
- Don't add credits, "built with", "inspired by", or "powered by" lines.

## Check

Open http://127.0.0.1:8002 with the simulator running. Take a screenshot of both pages, then fix anything that breaks these rules before you finish.
