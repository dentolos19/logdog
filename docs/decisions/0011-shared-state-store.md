# 0011. Share One State Store

- Status: Accepted
- Date: 2026-12-24

## Context

Each project deployed its own Worker to keep its Alchemy state, here `logdog-state`. Each of those stores had its own login and secrets to look after. Denizen already runs a store, `denizen-state`, that is meant for every personal project.

## Decision

Deployed stages keep their state in `denizen-state` at `state.dennise.me`, which the Denizen repository provisions. The stack only names the store and never creates or removes it. State stays encrypted with `ALCHEMY_PASSWORD`, and `alchemy dev` still keeps its state on the machine. This replaces the state store described in [decision 0003](0003-alchemy-and-infisical.md); the rest of that decision stands.

The existing records were copied over, a deployment from the shared store was checked, and the old store was deleted on December 24, 2026.

Keeping one store per project was the alternative. It separates the projects fully, but repeats the same Worker and secrets in each one.

## Consequences

- There is one store to upgrade, watch, and back up, and its State page lists every project.
- If the store is down, no project can deploy. Running apps are not affected.
- The projects must use compatible Alchemy versions, so upgrade them together.
