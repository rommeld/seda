# Distribution boundary

Keep `seda` as the Rust import. The distribution name distinguishes this web framework without changing existing code. Reconsider names before the first upload if a collision appears. All four public packages use Rust 2024, MIT and `0.1.0-preview.1`. Exact prerelease requirements keep implementation crates aligned.

| Source package | Registry candidate | Library | Dependency key | Requires |
| --- | --- | --- | --- | --- |
| seda-path | seda-path | seda_path | seda-path | none |
| seda-writer | seda-writer | seda_writer | seda-writer | none |
| seda-macros | seda-macros | seda_macros | seda-macros | seda-path |
| seda | seda-web | seda | seda | all three |

`seda = { package = "seda-web", version = "=0.1.0-preview.1" }` is the proposed public declaration. The first two packages can proceed independently. `seda-board`, `seda-chat` and `seda-bench` stay private. The Datastar browser runtime and Star Federation MIT notice stay together in the example source, outside library archives.

On 2026-12-26 `GET https://crates.io/api/v1/crates/{name}` returned 404 for every candidate and underscore spelling. No owner or version was visible. This does not establish account rights. No lookup or dry run reserves a name. The maintainer must verify account eligibility and repeat all checks before tagging or uploading. A conflict blocks release until a replacement is checked and the complete graph is retested.

Rust 1.91 rejects multra 3, which requires 1.95. The library has no optional feature switches. Test every change to the minimum with a newly resolved consumer. Test platform additions natively, including private file handling. Require a release note and a new preview before raising the minimum or removing a platform. The development suite uses nightly. Linux CI is separate from the native Apple Silicon rehearsal. Do not claim Windows support from cross-compilation.
