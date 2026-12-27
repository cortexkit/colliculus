# Working in colliculus

colliculus is the CortexKit module for non-LLM AI work. The repository is
public. For each commit on main, GitHub runs format, clippy and all tests on
every release target, and the head releases only what passes there.

## Checks

Before you deliver:

```sh
cargo fmt --all --check
scripts/check-cortexkit-layout.sh
```

here, and on the remote build server clippy for the crates you changed and the
tests for what you changed, selected by a filter:

```sh
cargo clippy -p <crate> --all-targets --all-features --locked -- -D warnings
cargo test -p <crate> --locked --all-features <filter>
```

Compile and test only there, never on the Mac: use the bash tool's
`runon: "linux,4c,8gb"` without `net`, or `linux,8c,12gb` for a build of the
whole workspace. The servers are shared and scarce. So don't run the whole suite
unless your brief asks for it, don't repeat a green run, and don't run a red one
again without a change. `cargo check` first saves the most when much has changed.
Finish or cancel every job you started.

Always pass `--all-features`, so the test-only fakes compile and run. Then run
`cargo check -p <crate> --locked` once without it: that is what people get, and an
import that only a feature brings in breaks nothing else. If your
change touches Windows-only code (`#[cfg(windows)]`, paths, processes, file
permissions), say so in your report, so the head watches GitHub's Windows runs.

A `runon` job works on its own copy of the source on the build server, so it
can never disturb your local files, and serializing cargo matters only for
local runs. If a remote run's result is lost (`outcome_unknown`), treat it as
lost and run it again.

The job takes its copy the moment you start it. Start it in a step after the
edit, never in the same one: otherwise it may miss the edit and pass for the old
code. Look for your new test's name in the output. Tracked files are read-only
there; to generate samples, copy the tree to `$TMPDIR/src` and build it with
`CARGO_TARGET_DIR=$TMPDIR/target`, never with the inherited target folder.

## Rules

- The contract crates are normative: `cortexkit-role-media` and its
  conformance kit, `cortexkit-role-routing`. Read their source in the cargo
  registry instead of guessing a shape. If one contradicts your brief, stop
  and report.
- Stay inside your file fence. If you need a new dependency, module or seam
  in a file you don't own, stop and report.
- No credential, key or token in code, config, logs, Debug output, test
  fixtures or test names. Tests use invented account and credential ids.
- Tests that spawn `ck-subc` set `XDG_DATA_HOME`, `XDG_RUNTIME_DIR` and
  `XDG_CONFIG_HOME` on the child's command.
- Tests never reach the network. Vendor adapters are tested against local
  HTTP fakes that answer with the request and reply shapes the vendor's API
  reference documents.
- Comments explain why, for a reader who has never seen the plan or the
  campaign. No slice ids or task ids in code or comments.
- `docs/` is for public material only.
- Never use `git stash push` or `git stash pop`. Every worktree of this
  repository shares one stash ref, so two workers stashing at the same time
  pop each other's work. To set changes aside, commit them on your own task
  branch, or write `git diff > file` and apply it back.
