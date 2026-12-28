# How to add a new version

Use these steps so that new versions stay as clear as the old ones. Replace `NN` with the new number, for example `73`.

1. Make one change at a time, then run the tests.
2. Commit the code with a clear message (see below).
3. Write `docs/versions/vNN.md` from the [template](docs/governance/VERSION_NOTE_TEMPLATE.md).
4. Add one row to the [index](docs/versions/README.md).
5. Update changed documents and diagrams, and add them to [Documents by version](docs/DOCS_BY_VERSION.md). Commit them with the note and the index.
6. Tag the version and push:

```
git tag vNN
git push origin HEAD
git push origin vNN
```

Before you push, update the [document register](docs/governance/DOCUMENT_REGISTER.md) and run `python tools/check_docs.py`. See the [documentation policy](docs/governance/DOCUMENTATION_POLICY.md).

## Commit messages

Start with the type, then say what changed in a few words.

| Type | Use for | Example |
|---|---|---|
| `feat:` | New feature | `feat: add pause button` |
| `fix:` | Bug fix | `fix: save inventory atomically` |
| `perf:` | Faster or lighter | `perf: cache file hashes` |
| `refactor:` | Same behaviour, cleaner code | `refactor: split gui tabs` |
| `test:` | Tests only | `test: reset state after pool test` |
| `docs:` | Notes and README | `docs: add v73 note` |

When a commit fixes an issue, add its number: `fix: save inventory atomically (closes #1)`

## Honest notes

- If tests were not run, mark them ❌. Do not guess.
- If a fact is unknown, write "not recorded".
- Say what still does not work under **Open**.

## Never commit

`serviceAccountKey.json`, `client_secrets.json`, `token.json`, or log files.
