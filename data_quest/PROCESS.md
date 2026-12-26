# PROCESS.md

## Architecture

The whole production in one storyboard:

```text
 bls_daily_job · the four-act structure
 │
 ├─ act 1 · ensure_workspace ── catalogs, schemas, landing volume (idempotent)
 ├─ act 2 · loaders, in parallel
 │     ├─ BLS loader ── index-page scrape, byte-compare, 1-second politeness
 │     └─ population loader ── DataUSA snapshot
 └─ act 3 · refresh_pipeline ── starts the pipeline update once both loaders land

 BLS servers                    DataUSA API
 │                              │
 └──────────────┬───────────────┘
                ▼
                00_landing · volume bls_gov
                (the exact bytes, kept forever)
                │
                │  Auto Loader ── checkpointed, overwrites allowed
                ▼
                01_bronze · everything as STRING, column lists pinned
                │
                │  typing, delta_safe renames, keep_latest_by_key dedup
                ▼
                02_silver · cleaned, typed, deduplicated
                │
                ▼
                03_gold · the answer tables
                │
       ┌────────┴─────────┐
       ▼                  ▼
       Genie agent         analysts
       "Data Quest         (read-only
       Gold Q&A"           SELECT on 03_gold)

 dev target → data_quest_dev · prod target → data_quest_prod · same schemas in both
```

**Medallion layout with a landing zone, one Lakeflow declarative pipeline.** Two
small Python loaders download raw files into a Unity Catalog volume
(`00_landing`, volume `bls_gov`), and from there a single pipeline
(`bls_pipeline`) walks the data up the medallion staircase: `01_bronze` lands
every file as-is, `02_silver` cleans, types, and deduplicates, and `03_gold`
holds exactly the three answer tables the quest asks for, one per question.
The landing volume keeps the exact bytes the government servers sent me, so no
clever cleaning idea downstream can ever cost me the originals,the raw data
gets an offer it can't refuse.

**Bronze is all-STRING, no exceptions.** Everything in `01_bronze` lands as
plain strings and stays that way. BLS measure codes like `"01"` are
zero-padded strings, not the integer `1`; turn on schema inference and it
won't throw an error, it'll quietly rewrite `"01"` into `1` and your label
joins will silently produce NULLs for a chunk of the lookup table. That's
the scariest kind of bug,the kind that doesn't scream. The files that feed
everything downstream do get an explicit column list pinned, so a
silently-reordered BLS file fails loudly instead of shuffling data into the
wrong fields. And one more surprise from the DataUSA API: it returns a field
literally named `Nation ID`, and Delta flat-out refuses column names with
spaces. Every landing column now goes through a small `delta_safe()` rename.
Data, like life, finds a way,usually through your column names.

**Two separate idempotency layers, on purpose.** The "re-running ingestion
shouldn't reprocess anything" requirement is really two problems wearing
one trench coat, and I solved them at two different layers:

1. *Don't re-download.* The BLS loader discovers files by parsing the
   index page's `<a href>` links (no hardcoded filenames,a file BLS adds or
   removes tomorrow is picked up for free), then byte-compares each file's
   contents against what's already sitting in the landing volume: skip /
   new / updated. There's a one-second politeness delay between requests,
   because it's a free government server and I intend to stay on its nice
   list.
2. *Don't re-ingest.* Auto Loader's checkpoint tracks which files Bronze has
   already read. BLS republishes revisions under the *same* filename, so
   overwrites are allowed,otherwise Auto Loader would ignore a legitimate
   revision just because it had seen that path before.

Re-running the whole job is Groundhog Day, but a cheap one: nothing changes
unless something upstream actually changed.

**Silver dedups with a window function and types with a safety net.** For the
PR data, a `keep_latest_by_key` window over `_loaded_at` and `_origin_path`
keeps the newest copy of any row,when BLS revises a file, the later read
wins, and duplicate rows never make it downstream. The population side has a
sneakier story: the API's numbers arrive (via Auto Loader's JSON handling) as
strings like `"3.16128839E8"`, and casting that straight to `long` NULLs out
every single row, silently. Cast through `double` first, then to `long`.
Without that, the data goes down like the Titanic,quietly, in the dark,
without so much as an error message. The population columns are matched on
exact known names rather than defensive case-insensitive sniffing: the
contract is stable, and tight matching fails *loudly* when it's wrong, while
loose matching fails quietly, which is worse.

**Gold: PySpark primary, Spark SQL alternate,and both actually run.**
Rather than writing the SQL version once and leaving it in a comment like a
postcard nobody reads, every question's SQL alternate is wired into the
pipeline as its own real `*_sql` table.PySpark is the primary because the window-function
logic and tie-breaking read better with imperative control; SQL is the
alternate because at heart these are set operations, and set operations
dream in SQL.

**Q05 is not a quarter. It's the Usual Suspect.** Per `pr.txt`,BLS's own
field dictionary for this survey, landed in Bronze so I can quote it instead
of paraphrasing from memory,"M13, Q05, and S03 indicate annual averages."
The PR survey is quarterly-only, so `Q05` is the only annual marker that
actually appears in the data, and it walks into the annual sum wearing a Q
badge. Sum `Q01`–`Q05` and you double-count the annual total. So `Q05` is
excluded from the annual sums. When two years tie on the summed value, the
later year wins,arbitrary but deterministic, and documented right in the
code. If the totals are tied, I'm going back to the future.

**The human-readable label is built, not found,and its text comes from the
data.** `pr.series` is mostly numeric codes; the quest's "human-readable
label" exists nowhere in the raw files until you join `pr.series` against the
sector / measure / duration / class lookup files. The duration join isn't
cosmetic: it's what separates "percent change" from "index level", which
changes how a bare `value` should be read. `pr.series` also turned out to
have a `series_title` column (13 columns, not the 12 you'd assume), so that
rides along in Silver too. And the "Seasonally Adjusted" wording is resolved
from the seasonal lookup table rather than hardcoded,if BLS ever renames
it, the label follows the data instead of fossilizing in a string literal.

**Two catalogs, one codebase.** The dev target deploys to catalog
`data_quest_dev`, prod to `data_quest_prod`, with identical schema names in
both (`00_landing` through `03_gold`). One does not simply walk into prod.
The split lives in bundle variables in `databricks.yml`; the job takes the
catalog / landing-schema / volume names as parameters and hands them to the
loaders as plain `sys.argv`, so the exact same scripts run in both worlds
with zero edits.

**The job is a four-act structure.** `bls_daily_job`: act one,
`ensure_workspace` runs the setup notebook (creates the catalog, schemas,
and landing volume,idempotent, so re-runs are a shrug); act two, the two
loaders run *in parallel* as Python script tasks (a two-person heist, and
the BLS one takes longer); act three, `refresh_pipeline` starts the
pipeline update once both land. The loaders are `spark_python_task` scripts
rather than a notebook wrapper,easier to unit-test, no hidden notebook
state, no "works when I run the notebook" surprises.

**The loaders have real unit tests.** `tests/` covers the BLS loader's link
parsing and its skip/new/updated byte-compare logic, and the population
loader's fetch and snapshot writing, all against mocked `requests`,ten
tests, no network, no excuses. Getting there meant wrapping the loaders'
module-level run code in `main()` behind an `if __name__ == "__main__"`
guard, which is how I learned they used to ingest on *import*, like a
screen door that opens the house.

**A Genie agent serves the answers to stakeholders.** "Data Quest Gold
Q&A" is pointed at exactly the two gold tables, `bls_observations` and
`us_population_annual`,nothing upstream, no verification doubles, because
analysts want answers, not my homework. Its instructions carry the answer
conventions so the numbers come out the way the pipeline intended: sample
standard deviation for the population window, Q05 kept out of any sum of
quarters, later year wins a tie. And the agent isn't a hand-built workspace
artifact living outside source control,it's a `genie_spaces` resource in
the bundle, so dev and prod each get their own agent pointed at their own
catalog. Genie queries run under the viewer's own Unity Catalog
permissions, which is what makes the grants below more than a formality.

**Access-control bonus: it's the schemas.** Bronze, Silver, and Gold are
separate schemas in each catalog precisely so `resources/
grants_analyst_readonly.sql` can grant a read-only analyst `SELECT` on the
entire `03_gold` schema in one statement,automatically covering any gold
table added later, with no way for the grant to leak upstream. The moat goes
around the castle, not around each individual room.

## Trade-offs

Deliberate shortcuts, in order of how much they'd bother me in production:

- Scale. The data is tiny, so Silver and Gold fully recompute on every
  run. At real scale, Silver would stream with watermarked dedup and Gold
  would be partitioned by key.
- Cost. Everything runs serverless, and the daily schedule ships paused:
  BLS only revises this survey quarterly, so daily runs would just
  re-confirm the same numbers.
- Schema strictness. The main source files have pinned schemas; the small
  lookup tables don't. Fine at this size—anything bigger would get the
  same strict handling.

## AI usage

Full disclosure: I used an AI coding agent (Databricks' Genie Code)
heavily, the way you'd use a fast, tireless, occasionally overconfident pair
programmer on the job,and this is the part of the movie where the narrator
stops pretending the hero did it all alone.

Where it helped:
- **Debugging.** The quiet bugs in the Retrospective,the `3.16E8` cast,
  the `__file__` NameError in job script tasks, the `isin(tuple)` literal
  type error, Delta rejecting `Nation ID`,were diagnosed with the AI in
  the loop, mostly by having it pull the real task-run error output and
  trace the symptom upstream. In every case the fix was one line; the value
  was in finding the line.
- **Deployment legwork.** The DAB wiring (the dev/prod catalog split, the
  four-task job shape, a stale pipeline-id reference it found in the job
  YAML, the chicken-and-egg catalog bootstrap) was AI-assisted while I
  reviewed, hand-edited files alongside it, and called the shots.
- **Documentation** : leveraged AI to create docstrings and code-comments

## Retrospective

The hardest parts were all quiet bugs and cold opens, not Spark logic.

`pr.series` having a `series_title` column (13 columns, not 12) was the
first lesson in reading the actual header instead of the schema you
expect. The measure codes as zero-padded strings was the second: naive
inference doesn't throw, it just quietly mangles `"01"` into `1`,the kind
of bug that's obvious once you know to look for it and invisible until you
do, which is why Bronze stays all-string.

The sneakiest one: population values landing as `"3.16128839E8"`.
`cast("long")` on that string produces NULLs,not errors, NULLs,so
Silver's population table came up empty, the gold stats row failed its
expectation, and the pipeline kept failing and retrying while everything
*looked* fine. Zero rows is an error even when nothing errors. Fix was one
cast through `double`, and the diagnosis cost me far more time than the
cure.

Runner-up bloopers, for the DVD extras: Python script tasks in jobs run
*without* `__file__` defined, so the loaders' first run died on a `NameError`
until they got a fallback path; PySpark's `col.isin()` wanted a list and got
a tuple, which fails with an error message only a compiler could love; and
Delta rejecting `Nation ID` for having a space,there's a space on the
plane, and it's in my column names. Also worth writing down: relative
notebook references in bundle YAML need the `.ipynb` extension, and creating
the pipeline resource requires its catalog to already exist even though the
job's own first task is what creates the catalog,a chicken-and-egg solved
by running setup once by hand per environment. Every good franchise needs a
cold open.

## Deployment strategy

Prod deploys don't happen because someone typed `bundle deploy` into a
laptop at 2 a.m.,they happen on merge, by machine, in daylight. A GitHub
Actions workflow (`data-quest-prod-deployment`) owns the only road to prod:

```text
 push to main · any change under data_quest/**
 │
 ▼
 GitHub Actions · workflow data-quest-prod-deployment
 │
 ├─ concurrency gate · one deploy in flight at a time,
 │                   queued not cancelled
 ▼
 actions/checkout ── databricks/setup-cli
 │
 ▼
 databricks bundle validate --target prod
 (the bouncer: if validation fails, the deploy step never runs)
 │
 ▼
 databricks bundle deploy --target prod
 (runs as the SP_TOKEN service principal, not a sleeping human)
 │
 ▼
 prod target · catalog data_quest_prod
```

And zooming out from one deploy to the whole road,here's the branching
strategy that feeds the workflow: feature branches merge into dev, dev
folds into main through pull requests, and only a merge to main wakes
the GitHub Action:

```text
  ┌·······┐             ┌·············┐
  │       │ PR          |             │ PR
  │       ▼             |             ▼
──●───────●───────●─────────────●───────●──▶  dev · Deploy Bundle
  ▲               │ pull request           │ pull request    (manual,
  │               ▼                        ▼                 --target dev)
──●───────────────●─────────────●───────●──▶  prod (main)
                  └·············┘               │
                  hotfix: off main,             │
                  PR straight back              ▼
                                         GitHub Action
                    validate → deploy --target prod
                                         │
                                         ▼
                                  data_quest_prod
```

Dashed lanes are short-lived feature branches. The ▲ on the far left is
dev being cut fresh from main. The hotfix lane skips dev entirely,when
prod is on fire at 2 a.m. you don't route through a sandbox,you branch
off main, patch, and PR straight back, and the merge itself is what
wakes the workflow.

The rules, each one deliberate:

- **Merge to main is the release.** The trigger is a push to `main` that
  changes anything under `data_quest/**`, so the deploy can never be
  forgotten,it rides in with the merge. Yes, that includes this file: even
  a PROCESS.md edit sets off a prod run (validate first, deploy second,
  both idempotent at the bundle level, so a docs-only change is a cheap
  lap around the block).
- **One deploy at a time.** The concurrency group serializes runs, and
  `cancel-in-progress: false` means a queued run waits its turn instead
  of shooting a running deploy mid-flight. Nobody deploys over a deploy.
- **Validate is the gate, not a suggestion.** The workflow runs
  `bundle validate --target prod` before deploying, and the deploy step
  only executes if validation passes,a malformed bundle gets bounced at
  the door instead of breaking prod on arrival.
- **The machine deploys as a machine.** The CLI authenticates with
  `DATABRICKS_TOKEN` from the `SP_TOKEN` secret, a service-principal
  token, so deploys work when no human is watching and prod's history
  stays attributable to the pipeline, not to whoever happened to be awake.
- **Dev stays manual.** Iteration is still a local
  `bundle deploy --target dev`; the workflow guards only the prod door.
  Dev is the rehearsal where mistakes are cheap,prod is opening night,
  and only the workflow has a ticket.
