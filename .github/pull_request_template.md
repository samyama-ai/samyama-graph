## Base Branch Target 🎯

- [ ] Base branch is **`dev`** (switch GitHub's base dropdown from `main` to `dev` — only `promote/*`, `release/*`, and `hotfix/*` PRs target `main`; if you branched from `main`, run `git fetch upstream && git rebase --onto upstream/dev upstream/main` first)

## Description 📝

> Please provide a clear description of what this PR does and why.

## Related Issue 🎟️

> Link the issue this PR addresses, e.g. `Closes #123`.

## Type of Change 🏷️

- [ ] Bug fix
- [ ] New feature
- [ ] Documentation
- [ ] Refactor / cleanup
- [ ] CI / build / tooling

## FYI 🙋

> Tag (@) anyone who should be aware of this change.

## Testing ✍️

> How was this verified? Please confirm the following pass locally:

- [ ] `cargo fmt -- --check`
- [ ] `cargo clippy -- -D warnings`
- [ ] `cargo test`
- [ ] Added / updated tests for the change (if applicable)
- [ ] If touching MCP: new MCP tools, resources, prompts, and guards live only in `src/mcp/` (`sdk/python/samyama_mcp` is deprecated and feature-frozen, `#2523`)

## Screenshots 📸

> Add screenshots or output if it helps show the change (if applicable).
