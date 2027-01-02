"""A5 part 37: do the SHA-256 values in the two clean-up reports match files in the repository?"""
import hashlib, glob, openpyxl, pathlib
have = {}
for p in pathlib.Path('.').rglob('*'):
    if p.is_file() and '.git' not in p.parts:
        b = p.read_bytes()
        for x in (b, b.replace(b'\r\n', b'\n'), b.replace(b'\r\n', b'\n').replace(b'\n', b'\r\n')):
            have.setdefault(hashlib.sha256(x).hexdigest(), str(p))
for f in sorted(glob.glob('docs/archive/local-copy-2026-12-28/MPSAS_*_Report.xlsx')):
    ws = openpyxl.load_workbook(f)['Rename Map']
    rows = [r for r in ws.iter_rows(min_row=6, values_only=True) if r[2] == 'KEPT']
    miss = [r[3] for r in rows if r[8] not in have]
    print(f.split('/')[-1], 'kept', len(rows), 'found by hash', len(rows) - len(miss), 'not found', miss)
