import csv, hashlib, pathlib, subprocess

AUDIT = pathlib.Path(__file__).resolve().parent.parent
ROOT = AUDIT.parent


def git(*args):
    return subprocess.run(["git", "-C", str(ROOT), "-c", "core.quotepath=off", *args],
                          capture_output=True, text=True, encoding="utf-8", check=True).stdout


def project_files():
    """Tracked and new files outside audit/."""
    out = git("ls-files", "-z", "--cached", "--others", "--exclude-standard")
    return sorted({p for p in out.split("\0") if p and not p.startswith(AUDIT.name + "/") and (ROOT / p).is_file()})


def file_hash(path):
    """Hash with line endings normalised, so another computer's git settings do not look like a change."""
    return hashlib.sha256((ROOT / path).read_bytes().replace(b"\r\n", b"\n")).hexdigest()


def read(name):
    with open(AUDIT / name, newline="", encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))


def write(name, fields, rows):
    with open(AUDIT / name, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fields, lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
