# Seda

seda is an opinionated Rust web framework for server-driven hypermedia applications. The server owns application state, HTML is the representation, and HTTP connections can remain active for as long as the application requires.

## Conventions

- Always use modern, idiomatic Rust.
- Update `README.md` only if the user explicitly requests it.

## Commits

Run `.githooks/pre-commit` on the staged changes before committing. Treat every warning as a failure, even if the hook exits successfully. Fix the code, restage, and rerun the hook. Commit only when it passes without warnings.
