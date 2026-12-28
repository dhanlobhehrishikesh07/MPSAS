> **Status:** Current · **Last checked:** 2026-12-28 @ ac79e89

# Documentation policy

**Owner:** dhanlobhehrishikesh07

## Status
| Status | Meaning |
|---|---|
| Current | Compared with the code at the commit shown |
| Partly old | Some content no longer matches the code |
| History | A record of its time; not updated |
| Not checked | Not yet compared with the code |

## Life of a document
New (Not checked) → Current → Partly old → updated to Current, or kept as History.

## Done means (for every version)
1. Code and tests are committed.
2. The version note and its index row are written.
3. The register is updated for every document the change affects.
4. `python tools/check_docs.py` passes.

## Rules
- One document has one file. Git keeps old revisions.
- Never mark a document Current without comparing it with the code.
- New documents get the next free ID. IDs are never reused.
- Do not edit `archive/`.

## Where documents live
| Folder | Holds |
|---|---|
| `current/` | Maintained documents |
| `history/` | Records of their time; not updated |
| `governance/` | Policy, register, gap list, template |
| `diagrams/`, `versions/` | Diagrams and version notes |
| `archive/` | Frozen copy |

## Names and headers
- New files use lower-case words joined with hyphens. Standard project files keep their names.
- Files in `current/` and `governance/` start with a status line (the template is excepted).
