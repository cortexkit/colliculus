# Working in colliculus

colliculus is the CortexKit module for non-LLM AI work. The repository is
private and has no GitHub CI, so these local gates are the only checks a
change gets. Run every one before you commit.

## Gates

```sh
cargo fmt --all --check
cargo build --locked
cargo test --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
```

Run the same four on Linux too, on the remote build server (the bash tool's
`runon: "linux"` option). Run Windows clippy with
`cargo clippy --workspace --all-targets --locked --target x86_64-pc-windows-msvc -- -D warnings`:
on this Mac if that target is installed, otherwise with the Windows builder (`runon: "windows"`).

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
