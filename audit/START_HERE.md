# Start here (every session)

## First line of every session
Say which way you work and from which commit:
- **"I cloned the repository at <commit>."** or
- **"I cannot clone. Please run `audit/PACK.bat` and upload the zip."** Then wait.
If you cannot run code or create files, discuss only and do not update records.

## Delivery
Git is the master copy. Commit locally, then run `python audit/tools/make_update.py <start-commit> <folder>`,
test `update.sh` on a local bare copy (`REPO_URL=<copy>`), and give the owner one zip of that folder.
Never push for the owner. After the owner reports SUCCESS, compare GitHub with what you tested.
One audit chat at a time.

1. Read `STATE.json`, `PLAN.md`, the newest note in `sessions/`, and the open rows in `registers/`.
2. Run `python audit/tools/check_audit.py`. If it fails, repair the records first and say so.
3. Do the one step named in `STATE.json` (`next`), unless the owner asks for another. Say which in your first line.

## Truth order
1. Observed behaviour. 2. Code. 3. Audit registers. 4. Docs and comments (claims to check, never proof).
What the project SHOULD do comes from requirements the owner approved, not from code or old docs.

## Modes (`STATE.json` `mode`)
- `audit`: change nothing outside `audit/`.
- `fix`: only after the owner asks. Failing test first, smallest fix, related tests, then mark `FIXED`.
- A later session re-checks the fix and what it touches before `VERIFIED`. Then start a new baseline round.

## Rules
- No finding without evidence. `LEAD` until reproduced or shown by calculation.
- Evidence level: `reading`, `simulated` or `real`. Never present one as a higher one.
- State what was `NOT CHECKED`. Never invent results. Never weaken a test to make it pass.
- Check maths against an independent source, not against the code under test.
- Never delete a register row or reuse an ID. Change its status and add the reason in `note`.
- Never save keys, passwords, tokens or personal data, including inside logs.
- Every problem or doubt gets a row. Chat is not memory.

## Before finishing
Update the registers, add evidence to `evidence/MANIFEST.csv`, write `sessions/<date>-<step>.md`
(done, checks run, NOT CHECKED, decisions, next), set `STATE.json`, run the checker, commit,
and tell the owner in a few plain lines.
