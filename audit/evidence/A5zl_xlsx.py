"""A5 part 37: print every non-empty cell (formula, then stored value). Usage: python audit/evidence/A5zl_xlsx.py FILE..."""
import sys, openpyxl
for f in sys.argv[1:]:
    wf, wv = openpyxl.load_workbook(f), openpyxl.load_workbook(f, data_only=True)
    print('########', f.split('/')[-1], wf.properties.creator, wf.properties.created)
    for ws in wf.worksheets:
        print('=====', ws.title, ws.sheet_state, 'hidden rows', [k for k,d in ws.row_dimensions.items() if d.hidden], 'hidden cols', [k for k,d in ws.column_dimensions.items() if d.hidden])
        for row in ws.iter_rows():
            out = []
            for c in row:
                if c.value is None: continue
                v = str(c.value)
                if c.data_type == 'f': v += f' -> {wv[ws.title][c.coordinate].value}'
                out.append(f'{c.coordinate}={v}')
            if out: print(' | '.join(out))
