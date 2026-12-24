# Working in colliculus

colliculus is the CortexKit module for non-LLM AI work. The repository is
private and has no GitHub CI, so these local gates are the only checks a
change gets. Run every one before you commit, even where your brief says the
full gates are left to the merge: the workspace is small, and this rule wins.

## Gates

```sh
cargo fmt --all --check
cargo build --locked
cargo test --locked --all-features
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
scripts/check-cortexkit-layout.sh
```

Run the same cargo gates on Linux too, on the remote build server (the bash tool's
`runon: "linux,8c,12gb"` option, without `net` and with a `timeout` of at most
one hour: such a job starts in seconds, a bigger one can wait 20 minutes). Don't run Windows gates yourself: the repository's
GitHub CI runs fmt, clippy and the tests natively on Windows x64 and arm64 (and
on every other release target) for each commit on main, and the head merges only
what CI passes. If your change touches Windows-only code (`#[cfg(windows)]`, paths,
processes, file permissions), say so in your report so the head watches that CI
run.
Run tests and clippy with `--all-features` everywhere, so the test-only fakes
compile and run.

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
