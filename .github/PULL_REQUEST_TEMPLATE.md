<!-- Read CONTRIBUTING.md first. Report a security problem privately (SECURITY.md), never in a pull request. -->

## Summary

- What changed and why:
- Linked issue (if any):

## Checklist

- [ ] Every commit carries a `Signed-off-by:` line (`git commit -s`), certifying the [Developer Certificate of Origin](https://developercertificate.org/).
- [ ] `dev/scripts/gate.sh fmt clippy test` passes, or the hosted Gate does and I say here what I did not run locally.
- [ ] New behaviour has tests, and a fix has a test that fails without it.
- [ ] User-visible changes are noted under `## [Unreleased]` in `CHANGELOG.md`.
- [ ] No real credentials, tokens, customer data, project numbers or personal paths are included (see `CONTRIBUTING.md#placeholders`).

### Compatibility

- [ ] **Manifest contract:** every manifest that loaded before still loads (a schema or loader change refuses nothing that was accepted), or this change is not about manifests.
- [ ] **Output contract:** no output column, control name, state or commit layout changes, or the change ships a supported migration and nothing already extracted is lost.
- [ ] **Diagnostics registry:** every new failure path has a diagnostic code with a hint of at most 160 characters, in the registry TSV and in `docs/reference/diagnostics.md`.
- [ ] **Docs:** the pages that state a changed command, flag, document field, code or name are updated, and a new page is linked once from `docs/README.md`.
