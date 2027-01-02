"""A5 part 37: compare the two archived function lists cell by cell with the reviewed workbooks."""
import glob, openpyxl, hashlib
def cells(f):
    wb = openpyxl.load_workbook(f, data_only=False)
    return {(ws.title, r, c): ' '.join(str(v).split()) for ws in wb.worksheets
            for r, row in enumerate(ws.iter_rows(values_only=True), 1) for c, v in enumerate(row, 1) if v is not None}
files = sorted(glob.glob('docs/archive/local-copy-2026-12-28/files/*functions_list.xlsx')) + \
        ['docs/history/reference/functions-list.xlsx'] + sorted(glob.glob('docs/diagrams/function-batches/*.xlsx'))
data = {f: cells(f) for f in files}
for f, d in data.items():
    print(hashlib.sha256(open(f,'rb').read()).hexdigest()[:12], len(d), 'cells', sum(map(len, d.values())), 'chars', f)
for i, a in enumerate(files):
    for b in files[i+1:]:
        A, B = data[a], data[b]
        diff = [k for k in A.keys() | B.keys() if A.get(k) != B.get(k)]
        cols = {}
        for k in diff: cols[(k[0], k[2])] = cols.get((k[0], k[2]), 0) + 1
        print(a.split('/')[-1], 'vs', b, ': differing cells', len(diff), sorted(cols.items()))
