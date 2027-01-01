# Contributing to tocsin

The [shared rules](https://github.com/escarcelle/.github/blob/dev/CONTRIBUTING.md) for commits, releases and checks apply here.

## Rules

- `grafana-dashboard.json` reads series names and labels as text. Update the dashboard with any rename.
- When a panel reads a series or a label tocsin does not serve, a test in `internal/obs` fails. It also fails on a rule in `alerts/promql.yaml` that has no Overview tile.
- Save a dashboard change made in the Grafana UI with Export, then Export as code, choosing the V2 Resource model.
- A change to `grafana-dashboard.json` takes `fix:` or `feat:`. Under `chore:` or `docs:` it replaces the dashboard's OCI artifact at the current version tags, and the GitHub Release keeps the old file.
