# TraderLab project instructions

The original Stock Trading, PAM, and Options master documents are stored as plain Markdown in `docs/courses/`. Read those files directly before changing or assessing strategy rules; do not ask for re-uploads or wrap them in encryption. The repository is the intended permanent source for this material.

## Use TraderLab from Claude Code

Start TraderLab with the normal local launcher. The user signs in once in their own terminal with `python traderlab_cli.py login USERNAME`; the password prompt is interactive. Do not ask for passwords or the cached session credential in chat. CLI sessions expire according to the existing app session policy; the user can revoke the CLI session with `python traderlab_cli.py logout`.

- Discover available JSON reads: `python traderlab_cli.py routes`.
- Inspect the workspace: `python traderlab_cli.py get dashboard`, `get portfolios`, `get scanner_workspace`, or `get broker_status`.
- Review a strategy or its stored bars: `python traderlab_cli.py get strategy_guide key=cap` or `python traderlab_cli.py get history symbol=SPY strategy=cap`.
- Only start a scan when requested: `python traderlab_cli.py scan --strategy cap --symbols SPY --grade 3 --history-source ibkr --fetch` scans exactly one ticker, using the synced IBKR cache and read-only Gateway/TWS downloads for gaps. Omit `--history-source ibkr` to prefer private imports and omit `--fetch` to disable downloads. Do not pass an index universe with `--symbols`. Use `python traderlab_cli.py wait JOB_ID --seconds 60` and `get scan_job id=JOB_ID` for progress, results, or per-symbol coverage blockers and provider errors. A wait timeout does not cancel the scan.
- To use a different local port, put `--port PORT` before the subcommand. All results are JSON on stdout. There is no arbitrary write command, admin elevation, or live-order access through this CLI.

### IBKR fundamentals

Use `python traderlab_cli.py get fundamentals symbol=SPY` for cached data and status. If the user needs a refresh, run `python traderlab_cli.py fundamentals SPY` and have them sign in to IBKR with their PAPER username in the desktop browser. Add `--force` for an already-fresh snapshot. A new ticker needs a contract ID from connected TWS or IB Gateway. Run the Update launcher to install Playwright if necessary. Do not request IBKR credentials. Current snapshots are not dated historical inputs, and IBKR does not provide IBD ratings.
