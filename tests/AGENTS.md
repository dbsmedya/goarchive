# GoArchive tests — agent automation

[`tests/README.md`](README.md) is the single source of truth for how goarchive's tests are
defined and run. It is written for people. This file only says how an agent carries that out:
which commands to run, in which order, and what to report. It defines no test, layer or
method of its own. Where it names a command or a rule, `tests/README.md` is the authority; if
the two ever disagree, `tests/README.md` wins and this file is corrected.

This file is also the gate instructions file named by `CLAUDE.md`, and the owner of the
measured baselines below.

## Before any database command

For single-layer work only. A gate run skips this section: the gate checks the estate in its
own `estate` stage, and a down estate is a RED gate to report, not something to fix.

1. Check the containers are up: `docker ps` shows ports 3305, 3307 and 3308. If not, run
   `make test-up`. If a connection still fails, stop and ask the operator.
2. In the same shell, load the credentials:

   ```bash
   set -a; source tests/.env; set +a
   ```

3. Query a database only through the wrapper, never `mysqlsh` directly
   (`tests/README.md` → *Querying the test databases*):

   ```bash
   tests/scripts/mysql-query.sh <port> "<sql>"
   ```

| Server | Host | Port | Database |
|--------|------|------|----------|
| Source | 127.0.0.1 | 3305 | sakila |
| Archive | 127.0.0.1 | 3307 | (destination) |
| Replica | 127.0.0.1 | 3308 | (replication-lag tests) |

The schema, the replica topology and the `+03:00` destination are described in
`tests/README.md` → *Prerequisites*.

## Running the gate

You are given one SHA. Run these steps in order from the repository root. Where a step says
stop, report `OVERALL: BLOCKED` with the reason and do nothing further.

**Start the gate exactly once, and run no command other than the ones below.** Never run
`make test-up`, `docker`, another `make` target, `make gate` itself or a second
`gate-start.sh`, even when the gate fails because a server is down. A failed gate is the result:
report it as `RED`.

1. **Check the tree.** Run:

   ```bash
   git rev-parse HEAD
   git diff --quiet && git diff --cached --quiet
   ```

   Stop if the first line is not the given SHA, or if the second command exits non-zero
   (uncommitted changes to tracked files). Never check anything out; the tree is prepared for
   you.

2. **Check nothing else is testing.** Run:

   ```bash
   pgrep -fl '[r]un-gate\.sh|[r]un-tests\.sh'
   ```

   Stop if it prints anything, and name what is running. The estate is shared, and two test
   runs on it fail each other.

3. **Start the gate, once.** It runs detached, with `tests/.env` loaded, so it does not have
   to fit one tool call. Run only once:

   ```bash
   bash tests/scripts/gate-start.sh
   ```

   If it exits 1 naming `tests/.env`, stop: create no file. If it exits 1 otherwise, stop and
   report its output. On exit 0, its output names the run: `Gate evidence directory: <dir>`
   (and the console file). Never use any other directory under `tests/results/gate/`. What
   `make gate` runs is described in `tests/README.md` → *`make gate` — use this rather than
   assembling the steps*.

4. **Wait for it.** Give each call a 600000 ms timeout:

   ```bash
   bash tests/scripts/gate-wait.sh <dir>
   ```

   - Exit 3: still running. Run the same command again, unless it printed `elapsed:` of 1800 s
     or more: then stop with `BLOCKED (gate still running)`, naming `<dir>`, and start nothing.
   - Exit 4: `run.tsv` says `RUNNING` but no gate process is alive. Stop with
     `BLOCKED (hung run)`.
   - Exit 2: stop with `BLOCKED` and its output.
   - Exit 0: the run has finished; go to step 5 with its `outcome:` and `duration:` lines.

5. **Read the verdict.** Run:

   ```bash
   cat <dir>/run.tsv <dir>/summary.txt
   test -f <dir>/complete
   ```

   The verdict is `GREEN` only if all of these hold: in `run.tsv`, `outcome` is `PASS`,
   `command_exit` and `recording_exit` are `0`, `source_sha` is the given SHA, `dirty` is `clean`
   and `part` is `all`; `test -f <dir>/complete` exits 0; and step 4's duration is at most 900 s.
   A run that is green except for its duration is `RED (over the 900 s ceiling)`. Anything else
   is `RED`.

6. **Report**, in this form:

   ```text
   SHA: <given SHA>
   Run: <run_id from run.tsv>
   Duration: <seconds from step 4> s (ceiling 900 s)
   <each stage line from summary.txt, as printed>
   Skips off the list: none | <each test name, with its reason as the log prints it>
   OVERALL: GREEN | RED | BLOCKED (<reason>)
   ```

   Each `summary.txt` line carries the stage's status and its counts, such as the integration
   stage's `PASS=n FAIL=n SKIP=n` (`tests/README.md` → *Test result counts*).

   The skips behind that `SKIP=n` are the `--- SKIP` lines of `<dir>/integration.log`. Hold each
   against `tests/README.md` → *Expected skips*, *Integration on the local estate*: a SKIP on that
   list is expected and needs no mention; one that is not on it is a finding, named on the
   `Skips off the list` line. The line does not change the verdict, which step 5's conditions give.

Change nothing: no fix, skip, relaxed test, re-run, baseline edit, file edit or commit. A red
gate is the finding; report it.

CI runs only the gate's non-database stages (static checks and unit tests). A green CI is not a
green gate; only this run's `OVERALL: GREEN` is.

## Running a single layer

Use these only when a task asks for one layer; the gate runs them all in the right order.

| Layer | Command | `tests/README.md` section |
|-------|---------|---------------------------|
| Unit (no database) | `go test ./... -count=1` | *Unit tests* |
| Integration | `bash tests/scripts/run-tests.sh --setup --integration-only` | *Integration tests* |
| E2E (Sakila) | `make e2e` | *Sakila E2E tests* |
| Validation demos | `make e2e-examples` (needs a seeded estate) | *Validation demos — preflight MUST fail* |

`make e2e` is the whole E2E procedure (reset, seed, run). Run its individual steps only when a
task says why.

A layer's run is read the same way. `tests/README.md` → *Expected skips* lists, for each place a
run happens (a Mac's `make check`, the local estate, the L1 to L5 containers, GitHub's Windows and
Linux jobs, the matrix rows), the tests that skip there by design. A SKIP on that environment's list
is expected; a SKIP of any other test, or of a listed test in an environment that does not list it,
is a finding and is reported by name with its reason.

The full environment matrix and the gate on every supported image run on GitHub, not here
(`tests/README.md` → *The full matrix runs on GitHub*, which says when each runs). They start by
themselves on the dev→main pull request, and the coordinating agent reads their summary tables on
that PR, holding the skips they count against `tests/README.md` → *Expected skips* (*GitHub Linux*
and *GitHub matrix rows*). The coordinating agent, not the gate agent, pushes `verify/<sha7>` or `verify-gate/<sha7>`
only for an ad hoc run the operator asks for. The same section says when a gate runs at all; a gate
agent is given a SHA only when a change's local checks call for a full gate
(`tests/README.md` → *Which checks a change needs*) or the operator asks for one.

## Measured baselines

Measured by their runners, never calculated from a diff. The coordinator updates this section
after the runner reports; a gate agent never edits it. Each item holds its latest measurement
only; the earlier ones are in this file's git history.

- **Integration inventory, plain estate:** locally `PASS=2908 FAIL=0 SKIP=71`, measured by the
  gate run `20261210T225013Z-82281` on 2026-12-10, at `cf576dd`. On GitHub
  `PASS=2585 FAIL=0 SKIP=69` on each of the six images, measured by *Gate verify* run 44011678235
  on 2026-11-17, at `0edaf64`, an earlier inventory. A local run's counts differ from GitHub's by
  the tests that skip there (`tests/README.md` → *The full matrix runs on GitHub*). The runner counts every test the `integration` tag compiles, unit tests included, in
  the product packages (`tests/harness` is not among them). Re-measure after adding or removing
  tagged tests.
- **Gate duration:** the whole gate must finish within 900 s (15 min), a ceiling the verdict
  checks from `run.tsv` (step 5). The last whole local gate took 623 s, on the local inventory
  above (run `20261210T225013Z-82281`, at `cf576dd`).
- **The group estate's gate (GRG-1):** the gate with `TOPOLOGY=group` and `tests/.env.group`
  loaded, as the two parts `run-gate.sh --part integration` and `--part e2e`. It has its own
  inventory and times: the 900 s ceiling above is the whole plain gate's, and the group estate's
  integration stage runs one package at a time. On GitHub: `PASS=2688 FAIL=0 SKIP=13` on each of
  the three images (*Gate verify* run 44011678235, at `0edaf64`). Locally (at `1919cbf`, 8.4.13, a
  Mac, one part at a time): the integration part `PASS=2685 FAIL=0 SKIP=10` in 612 s (run
  `20261116T225417Z-30688`), and the e2e part `Passed: 14 Failed: 0` and `Passed: 6 Failed: 0` in
  367 s (run `20261116T230455Z-49179`). The plain estate's e2e part took 321 s at the same SHA
  (run `20261116T231136Z-55139`).
- **Release verify on GitHub:** at `0edaf64` (2026-11-17), *Gate verify* run 44011678235 took
  18 minutes for 20 jobs, and *Matrix verify* run 44011681638 took 17 minutes for 37 jobs, with
  35 of 35 rows OK.
