# Rehearse 0.1.0-preview.1 locally

Use a clean detached checkout, Python 3.13, uv, Git and rustup. Keep the output outside any checkout. The registry binds only to `127.0.0.1:39137`. The README smoke test needs port 8082. The scripts need internet access for third-party dependencies but no publishing credentials.

```sh
rustup toolchain install nightly stable 1.95.0
base=$(mktemp -d)
git worktree add --detach "$base/check" HEAD
cd "$base/check"
python3 release/stage.py "$base/first"
python3 release/stage.py "$base/second"
cmp "$base/first/report.json" "$base/second/report.json"
uv run --no-project --python 3.13 --with pytest-playwright playwright install chromium
uv run --no-project --python 3.13 --with pytest-playwright --with opentelemetry-proto==1.38.0 python release/consume.py "$base/first"
```

`stage.py` exports HEAD without Git metadata. The archive inventory therefore excludes `.cargo_vcs_info.json`. The report records the source commit, lockfile digest, toolchain, files and checksums. Cargo generates normalized manifests, the original manifests and per-package locks. Only internal versioned edges in the disposable copy select `stage`. The normalized manifest and lockfile use its loopback URL. Do not distribute these local archives. Every package is verified and dry-run before indexing. A missing dependency stops the run. Correct the graph and restart with an empty output. Never overwrite a release version.

`consume.py` uses a fresh Cargo home and compiles the README with minimum and stable Rust. It checks metadata and lockfile checksums against the report. It copies only example and benchmark sources into a separate consumer workspace. The tests use synthetic chat and a local collector. Keep all logs and test outputs private. Compare the two reports before deleting temporary directories.

## Release checks

Run `cargo test --workspace --locked`, `cargo test --locked --workspace --all-features`, `cargo test --locked -p seda-board -- --ignored` and `cargo doc --workspace --locked --no-deps`. The UI suite checks ownership and typed arguments. Route cases exercise encoding and decoding, not randomized property coverage. The board pressure suite covers stalled readers and shutdown. The chat suite covers HTTP/2 reset and storage. The browser workflow covers isolated sessions, TLS, buffering, collector loss and restart. Keep benchmark builds with local login separate from the release target. Check `git status --porcelain` afterward.

## Approval and recovery

Without maintainer approval, stop before tagging. Recheck all package names, normalized spellings, owners, versions and `git ls-remote --tags origin` immediately before release. Match the report revision to the reviewed SHA. Stop if the tag already exists locally or remotely. Never force or move a tag. After separate approval, create an annotated `v0.1.0-preview.1` at that SHA and compare `git rev-parse 'v0.1.0-preview.1^{commit}'` with the report. Repeat this procedure in a fresh detached checkout of the tag. Diff inventories and extracted file hashes on any mismatch.

Actual crates.io uploads and public release notes require separate approval. Use the unmodified checkout. Wait for each prerequisite to resolve in a new consumer before proceeding. After partial publication, verify the existing versions and checksums first. Resume only missing packages. A changed package needs a new version, an updated lockfile and another rehearsal.

## Draft the announcement

Run the load matrix separately on an idle Apple Silicon host. Use a temporary source tree so its login-enabled binary cannot replace any deployment binary. Pass only the resulting local JSON lines to the draft generator. Keep the draft and raw output outside Git. Attach the sanitized report to the review before publishing notes.

```sh
mkdir "$base/load"
git archive HEAD | tar -xf - -C "$base/load"
(cd "$base/load" && cargo rustc --release --locked -p seda-chat --features otlp -- -C debug-assertions=yes && python3 benchmarks/live.py --seconds 2 --repeat 3) > "$base/load.jsonl"
python3 release/draft.py "$base/first/report.json" "$base/load.jsonl" > "$base/draft.md"
```
