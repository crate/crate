# Instructions for AI agents

`AGENTS.md` is the canonical instruction file for AI agents in this repository.
If another agent-facing file disagrees with it, this file wins.

The first part is shared by all CrateDB repositories and kept identical across
them. The second part is specific to this repository.

<!-- BEGIN SHARED v1: identical across CrateDB repositories.
     Edit the canonical copy and re-sync; do not edit here. -->

## Rules

AI-written code is allowed. The person you work with is fully responsible
for every line and must be able to explain it without you. The policy for
people is in the AI Usage Policy of CONTRIBUTING.

If `AGENTS.local.md` exists at the repository root, read it. It holds the
person's own git-ignored instructions and takes precedence over this file.

- Never post text for people: no `gh pr create`, `gh pr comment`,
  `gh pr review`, `gh issue create`, `gh issue comment` or similar. People
  write their own descriptions, comments and replies. If asked, give at
  most five plain lines of raw material: what changed, why, how tested.
- Ask before each `git commit` and `git push`.
- Do not add `Co-authored-by:`, `Assisted-by:` or `Signed-off-by:`
  trailers, and never accept a CLA. The person discloses AI use in the
  pull request.
- Commit messages are one imperative subject line without a period, plus
  a short body only when the reason is not visible in the diff.
- If you run without a person reviewing your work, stop. Do not
  contribute to this repository.

## Before writing code

- Check that nobody is already working on it (read-only):
  `gh issue view <n> --comments` and
  `gh pr list --state open --search "<keywords>"`.
  If an open PR covers it, or someone has claimed the issue, stop and
  point the person to it.
- For anything larger than a small, self-contained fix, check that an
  issue records an agreed design. If none does, stop and say so.
- If an assumption would change the result, ask. If a request or an
  existing design is wrong, say so and explain why.
- Keep it to one logical change, small enough to review in one sitting.
- When a document linked from this file applies, read it in full. Do not
  rely on fragments found by search.

## Code, comments and docs

Write for a reader who never saw your conversation.

- No comment is the default. Write the code first, then comment only what
  it cannot say: a server quirk, a workaround with an issue link, an
  ordering constraint, an invariant. Use short, simple sentences.
- Never refer to the task, the conversation or the change's history: no
  "now uses", "previously", "changed to", "as requested", "the problem
  you mentioned", "new helper", "updated".
- Do not add comments to code copied from elsewhere.
- No marketing words: "enhanced", "robust", "comprehensive", "seamless",
  "leverage".
- Doc comments follow the format the file already uses and do not
  repeat the signature. Private helpers usually have none.
- No commented-out code, no banner comments, no TODO without an issue
  link.
- Change docs only where behavior changed. Do not add overviews,
  tutorials, plans, notes or summary files.
- Plain ASCII: no em or en dashes, smart quotes, arrows or emoji.

## Changes

- Read the file and one neighbor first. Match their naming, structure,
  idioms and comment density.
- Look for an existing helper before writing a new one.
- Fix the cause, not a nearby symptom. Ask before a refactor larger than
  the task.
- Do not reformat or tidy code the task does not touch.
- No option, parameter or abstraction that nothing uses yet.
- Copy or adapt code from another project only if its license is
  compatible with this repository's `LICENSE`. Keep its copyright notice
  and name the source.
- Public behavior stays backward compatible unless the person agreed
  otherwise. Error messages name the bad value and say what to do.
- User-visible changes get a changelog or release-notes entry in the same
  change. Internal, test and CI changes do not.

## Tests

- Changed behavior needs a test that fails without the change. For a bug
  fix, run it both ways.
- Extend an existing test before adding one. Prefer parametrized tests
  over copies. Use realistic values, not `foo`, `42` or `alice`.
- Never weaken a correct assertion to make code pass. If a test was
  wrong, say so.
- When CrateDB behavior matters, check it on a running server and name
  the version. Do not infer it from client code or memory.

## Finding bugs

- Before calling something a bug, reproduce it, ideally as a failing
  test. If you cannot, say so: unverified reports waste maintainer time.
- Write the fix in the same session. Drop any fix that does not make the
  reproducer pass.
- If it may be a security issue, do not draft a public issue. Point the
  person to the private reporting process in crate/crate's `SECURITY.md`,
  which covers all CrateDB repositories.

## Reviewing

Rank findings: correctness and regressions, then compatibility, then
missing tests, then style. Cite file and line, mark each blocking or not,
and skip unrelated pre-existing issues. Give findings to the person; do
not post them.

## Boundaries

- Ask first: new dependencies, breaking changes, refactors beyond the
  task, pushing a branch.
- Never: push to the default branch, rewrite published history, commit
  secrets, edit lockfiles or generated files by hand.

## Before handing back

1. Review the full diff against this file and fix what you find.
2. Run `git status`. Remove anything not part of the change: notes,
   plans, debug scripts, logs, test output.
3. Run the checks CI runs. Do not assume a failure already exists on the
   default branch; check it.
4. Report in a few lines: what changed, what you ran, what failed and
   what you did not run. Do not summarize a diff the person can read.

<!-- END SHARED v1 -->

## About CrateDB

A distributed SQL database in Java. Every change runs on a cluster, so think
about mixed-version nodes during rolling upgrades, data written by older
versions, memory use and circuit breakers, and a node failing mid-query.

## Facts models get wrong

- The code under `org/elasticsearch/` is a fork that CrateDB maintains. There
  is no Elasticsearch REST API or query DSL. Do not apply Elasticsearch
  documentation or upstream patches without checking the local code.
- CrateDB speaks the PostgreSQL wire protocol, but its SQL is not PostgreSQL.
  It has no transactions: `BEGIN` only opens a scope for cursors declared
  `WITHOUT HOLD`, and `COMMIT` ends it. Check behavior in `docs/`.

## Layout and query path

- `server/`: the database. SQL engine in `io/crate/`, forked cluster,
  transport and index code in `org/elasticsearch/`. Test base classes in
  `server/src/testFixtures/`.
- `libs/sql-parser/`: ANTLR grammar, `AstBuilder`, AST in `io/crate/sql/tree/`.
- `libs/dex/`: `BatchIterator`, `Row`, `Projector`. `libs/shared/`: utilities.
- `extensions/`, `plugins/`, `app/` (bootstrap), `blackbox/` (Python tests and
  doctests), `docs/` (user docs, release notes in
  `docs/appendices/release-notes/`).

A query flows through `rest/action/SqlHttpHandler` or
`protocols/postgres/PostgresWireProtocol`, then `session/Session`, `SqlParser`,
`analyze/Analyzer`, `planner/Planner` (`LogicalPlanner`, optimizer rules in
`planner/optimizer/rule/`), and `execution/engine/` (`NodeOperationTreeGenerator`,
`JobLauncher`). Paths are under `server/src/main/java/io/crate/`.

## Where common changes go

- Scalar function: a class in `expression/scalar/<category>/` with a static
  `register(Functions.Builder)`, called from `ScalarFunctions`. Model:
  `expression/scalar/string/AsciiFunction`.
- Aggregation: `execution/engine/aggregation/impl/`, registered in
  `Aggregations`.
- Data type: `types/`, registered in `DataTypes`, plus the PostgreSQL mapping
  in `protocols/postgres/types/` and stream support.
- SQL statement or clause: grammar, `AstBuilder`, `sql/tree`, `AstVisitor`,
  `SqlFormatter`, then analyzer and planner. The swap table statement touches
  every layer and is a good model.
- Session setting: `metadata/settings/session/SessionSettingRegistry`. Cluster
  setting: `BUILT_IN_CLUSTER_SETTINGS` in
  `org/elasticsearch/common/settings/ClusterSettings`.
- System tables: `metadata/sys/`, `metadata/information/`,
  `metadata/pgcatalog/`.
- User-facing SQL changes also update the docs and
  `server/src/main/resources/sql_features.tsv`.

## Backward compatibility

- Anything sent between nodes implements `Writeable`. A new field is read and
  written only when `getVersion().onOrAfter(Version.V_x_y_z)`, on both sides.
  See `Version.minimumCompatibilityVersion()`.
- Test version-gated serialization with a stream set to the old version, as
  in `org/elasticsearch/cluster/metadata/RelationMetadataTest`.
- Stored metadata and index formats must stay readable. Check
  `MetadataUpgradeService` before changing them.
- Breaking changes ship only in a major release, are deprecated earlier where
  possible, and are recorded in the release notes. Ask before making one.

## Build and test

The build downloads the right JDK into `~/.m2/jdks/`. Do not install one.

```shell
./mvnw compile
./mvnw install -DskipTests=true            # once, before using -pl
./mvnw test -pl server -Dtest=PlannerTest -Dcheckstyle.skip
./mvnw test -pl server -Dtest=PlannerTest -Dtests.method=testSetTimeZone
./mvnw compile checkstyle:checkstyle
./mvnw compile forbiddenapis:check
ITEST_FILE_NAME_FILTER=<file>.rst ./blackbox/bin/test-docs
./blackbox/bin/sphinx                      # docs build, warnings fail
```

- The full `./mvnw test` takes long. Run the tests close to your change; CI
  runs everything.
- Tests are randomized. A failure prints a reproduce line with
  `-Dtests.seed=`. Rerun with that seed before changing code, and use
  `-Dtests.iters=N` to check that a fix is not luck.
- CI requires the tests, checkstyle, forbiddenApis, the docs build and Vale.

## Tests here

- Prefer unit tests. Analyzer and planner tests extend
  `CrateDummyClusterServiceUnitTest` and use `SQLExecutor`. Functions use
  `ScalarTestCase` or `AggregationTestCase`. Use `IntegTestCase`, in
  `server/src/test/java/io/crate/integrationtests/`, only when a cluster is
  needed.
- Name tests `test_snake_case`, like
  `test_join_conditions_are_pushed_to_both_sides`.
- Assert with AssertJ, or `io.crate.testing.Asserts` for `hasRows`, `isSQL`
  and similar. Checkstyle bans JUnit `Assert` and Hamcrest.
- Write SQL in text blocks. Use the `ESTestCase` random helpers and
  `DataTypeTesting` for value coverage. Prefer real objects over mocks.
- New doctest files must be added to `blackbox/test_docs.py`.

## Conventions

- New files start with the license header, copied from a neighbor.
- Checkstyle: static imports first, then all others; no star or unused
  imports; empty catch variables are named `ignored` or `expected`.
- Forbidden APIs include `CompletableFuture` async methods without an
  executor (use `io.crate.common.concurrent.CompletableFutures.supplyAsync`),
  `printStackTrace`, `File.deleteOnExit` and `System.gc`.
- Most public methods have no Javadoc. New doc comments use Markdown (`///`)
  with links like `[DataType#compare(Object, Object)]`.
- Release notes: user-facing changes go in the latest
  `docs/appendices/release-notes/<x.y.0>.rst`, under the matching section.
  Bug fixes go under "Fixes" in the patch release they are backported to,
  phrased "Fixed an issue where ...".
- Commit subjects are in sentence case, like
  `Add filter pushdown for left/right/full joins`. Prefix `Test:` or `Docs:`
  only when the change is not mainly code. Rebase onto `origin/master`, squash
  fixups, and make every commit compile.
- Docs are reStructuredText with lines of at most 79 characters, checked by
  Vale with the style in `.github/styles/`.

## Examples

```java
// BAD (restates the method name)
/// Returns the name of the column.
public String name() {

// GOOD (no doc comment needed)
public String name() {
```

```java
// BAD (refers to the task)
// Use the new helper as requested instead of the old loop
// GOOD (states a constraint the code cannot)
// Older nodes cannot read this field
if (out.getVersion().onOrAfter(Version.V_x_y_z)) {
```

## Boundaries here

Ask before changing serialization or on-disk formats.

## Resources

Load these as needed:

- [Contribution guidelines](CONTRIBUTING.rst), including the AI Usage Policy
- [Developer documentation](devs/docs/index.rst) and [tests](devs/docs/tests.rst)
- [Reference documentation](docs/index.rst)
