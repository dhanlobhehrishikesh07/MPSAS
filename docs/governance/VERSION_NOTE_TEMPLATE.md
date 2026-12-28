# Version note template

Copy the block below into `docs/versions/vNN.md`. For a filled example, see [v51](../versions/v51.md).

## Rules

- Every version has the header and sections A, B and C, in this order.
- **Types:** ✨ Feature · 🐞 Fix · ⚡ Performance · ♻️ Restructure · 🧪 Test
- **Risk (reviewer's judgement):** 🟢 small and local · 🟡 changes behaviour · 🔴 can affect data, startup or shutdown
- **Proof:** ✅ done · ❌ not done · ❓ unknown
- Missing facts are written as "not recorded", never guessed.
- A section with nothing to say gets "None".
- Small versions get short sections.

## Blank template

````markdown
# vNN · Short title

> **In one line:** what changed, in plain words.

| Date | Type | Risk | Size | Compare |
|---|---|---|---|---|
|  |  |  |  |  |

## 🛠️ A. For Developers

**Flow**
```
Before:  ...
After:   ...
```

| File | Change |
|---|---|
|  |  |

- **Behaviour change:**
- ⚠️ **Rule:**
- **Open:**
- **Proof:** code diff read ❓ · test in this version ❓ · tests run ❓
- **How to test:**
- **View:** `git checkout vNN` (previous: `vNN`)

## 🎓 B. For Faculty and Interviewers

**Project:** MPSAS is a Python file sync app using Firebase and Google Drive.

| Point | Explanation |
|---|---|
| Problem |  |
| Solution |  |
| Complexity |  |
| Trade-off |  |
| Concepts |  |

**Likely question:**
**Answer:**

## 🌍 C. For Everyone

An everyday comparison, then what the app does better now.
````
