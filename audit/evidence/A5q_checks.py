"""Secret and personal-data scan of every file not yet DONE, on extracted text, metadata and packed
diagram content. Prints file names and counts only, never the matched value.
Run from the repository root (needs pandoc, pdftotext, openpyxl)."""
import base64, csv, html, io, pathlib, re, subprocess, urllib.parse, zipfile, zlib
import openpyxl

PATS = {
 "private-key": r"-----BEGIN [A-Z ]*PRIVATE KEY", "google-api-key": r"AIza[0-9A-Za-z_\-]{35}",
 "oauth-secret": r"GOCSPX-[0-9A-Za-z_\-]{20,}|ya29\.[0-9A-Za-z_\-]{30,}", "github-token": r"gh[pousr]_[0-9A-Za-z]{30,}",
 "service-account": r"[\w.\-]+@[\w\-]+\.iam\.gserviceaccount\.com", "private-key-id": r"private_key_id\W+[0-9a-f]{40}",
 "email": r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}",
 "firebase-url": r"https://[\w\-]+\.(?:firebaseio\.com|[\w\-]+\.firebasedatabase\.app)",
 "drive-link": r"drive\.google\.com/\S*[\w\-]{25,}", "user-path": r"(?:[A-Za-z]:[\\/]Users[\\/]|/home/|/Users/)[\w .\-]+",
 "phone": r"(?<![\w.\-])(?:\+91[ \-]?)?[6-9]\d{9}(?![\w.\-])", "ip": r"(?<![\w.])(?:192\.168|10\.\d+|172\.(?:1[6-9]|2\d|3[01]))\.\d+\.\d+(?![\w.])",
}

def unpack(t):
    """Add text hidden in draw.io compressed <diagram> blocks and entity escapes."""
    extra = []
    for m in re.finditer(r"<diagram[^>]*>([A-Za-z0-9+/=\s]{100,})</diagram>", html.unescape(t)):
        try: extra.append(urllib.parse.unquote(zlib.decompress(base64.b64decode(m[1]), -15).decode("utf-8", "replace")))
        except Exception: extra.append("UNPACK-FAILED")
    return "\n".join([t, html.unescape(t), *extra])

def extract(p):
    s = p.suffix.lower()
    if s == ".png":
        b = p.read_bytes(); out = []; i = 8
        while i + 8 <= len(b):
            n = int.from_bytes(b[i:i+4], "big"); kind = b[i+4:i+8]; data = b[i+8:i+8+n]; i += 12 + n
            if kind == b"tEXt": out.append(urllib.parse.unquote(data.decode("latin-1")))
            elif kind == b"zTXt":
                k = data.index(b"\0"); out.append(urllib.parse.unquote(zlib.decompress(data[k+2:]).decode("latin-1")))
            elif kind == b"iTXt": out.append(data.decode("utf-8", "replace"))
        return unpack("\n".join(out))
    if s in (".docx", ".xlsx"):
        z = zipfile.ZipFile(p)
        out = [z.read(n).decode("utf-8", "replace") for n in z.namelist() if n.endswith((".xml", ".rels"))]
        if s == ".docx":
            out.append(subprocess.run(["pandoc", str(p), "-t", "plain"], capture_output=True, text=True, check=True).stdout)
        return "\n".join(out)
    if s == ".pdf":
        return "".join(subprocess.run(c, capture_output=True, text=True, check=True).stdout
                       for c in (["pdftotext", "-layout", str(p), "-"], ["pdfinfo", str(p)]))
    return unpack(p.read_text(encoding="utf-8", errors="replace"))

if __name__ == "__main__":
    rows = [r for r in csv.DictReader(open("audit/registers/COVERAGE.csv", encoding="utf-8-sig")) if r["status"] != "DONE"]
    hits = {}; failed = []
    for r in rows:
        try: t = extract(pathlib.Path(r["path"]))
        except Exception as e: failed.append(f"{r['path']}: {type(e).__name__}"); continue
        if "UNPACK-FAILED" in t: failed.append(r["path"] + ": packed diagram")
        for n, rx in PATS.items():
            c = len(set(re.findall(rx, t)))
            if c: hits.setdefault(n, []).append((r["path"], c))
    print(f"files {len(rows)} | extract failures {len(failed)}")
    for f in failed: print("  ", f)
    for n in PATS:
        h = hits.get(n, []); print(f"{n}: {len(h)} files")
        for p, c in h: print(f"   {c:4d} distinct  {p}")
