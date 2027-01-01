"""A5 part 32 (drawing files, D-009). Run from the repository root: python audit/evidence/A5zg_checks.py"""
import ast, base64, glob, hashlib, html, json, os, pathlib, re, struct, zlib
import urllib.parse as U, xml.etree.ElementTree as ET
A = 'docs/archive/local-copy-2026-12-28/XML/'; D = 'docs/diagrams/'
FILES = sorted(glob.glob(A + '*') + glob.glob(D + 'overview/*')) + [D + 'visual-master/visual-master.drawio', D + 'visual-master/visual-master.svg']
def clean(s):
    s = re.sub(r'<br\s*/?>|</div>|</p>|</li>', '\n', s or '')
    return ' '.join(html.unescape(re.sub(r'<[^>]+>', '', s)).split())
def source(p):
    b = pathlib.Path(p).read_bytes()
    if p.endswith('.png'):
        i = 8
        while i < len(b):
            n = struct.unpack('>I', b[i:i+4])[0]; t = b[i+4:i+8]; d = b[i+8:i+8+n]; i += 12 + n
            if t == b'tEXt' and d.startswith(b'mxfile'): return U.unquote(d.split(b'\0', 1)[1].decode())
    if p.endswith('.svg'): return ET.fromstring(b).get('content')
    s = b.decode('utf-8', 'replace')
    if p.endswith('.html'):
        return json.loads(html.unescape(re.search(r'data-mxgraph="([^"]*)"', s)[1]))['xml']
    return s
texts = []
for p in FILES:
    x = source(p); h = hashlib.sha256(pathlib.Path(p).read_bytes()).hexdigest()[:10]
    if not x:
        print(h, p, 'no diagram data (Mermaid render, text in foreignObject)'); continue
    for d in ET.fromstring(x).findall('diagram'):
        m = d.find('mxGraphModel')
        if m is None: m = ET.fromstring(U.unquote(zlib.decompress(base64.b64decode(d.text), -15).decode()))
        t = [clean(e.get('value') if e.tag == 'mxCell' else e.get('label')) for e in m.iter() if e.tag in ('mxCell', 'object', 'UserObject')]
        edges = sum(1 for e in m.iter('mxCell') if e.get('edge') == '1')
        print(h, p, 'page', d.get('name'), 'texts', sum(map(bool, t)), 'arrows', edges)
        texts += [v for v in t if v and v not in texts]
print('distinct texts', len(texts))
svg = pathlib.Path(A + 'MPSAS.drawio_2026-12-28_03-48-38.svg').read_bytes().decode('latin1')
imgs = {hashlib.sha256(base64.b64decode(m[2] + '==')).hexdigest() for m in re.finditer(r'data:(image/[\w+.-]+);base64,([A-Za-z0-9+/=]{40,})', svg)}
print('distinct embedded images in the large SVG', len(imgs))
src = {}
for f in glob.glob('**/*.py', recursive=True):
    if not f.startswith(('audit', 'tests', 'docs')): src.setdefault(os.path.basename(f), []).append(f.replace('\\', '/'))
n = 0; off = []
for t in texts:
    m = re.match(r'([\w.]+?)(\(.*?\))? ([\w/]+\.py):(\d+)', t)
    if not m: continue
    n += 1; c = src.get(os.path.basename(m[3]), []); c = [x for x in c if x.endswith(m[3])] or c
    found = [x.lineno for f in c for x in ast.walk(ast.parse(pathlib.Path(f).read_text(encoding='utf-8-sig')))
             if isinstance(x, (ast.FunctionDef, ast.ClassDef, ast.AsyncFunctionDef)) and x.name == m[1].split('.')[-1]]
    if not any(abs(x - int(m[4])) <= 3 for x in found): off.append(f'{m[1]} {m[3]}:{m[4]} actual {found}')
print('line labels', n, 'off by more than 3 lines', len(off)); print('\n'.join(off))
def grep(rx, files):
    for f in files:
        for i, l in enumerate(pathlib.Path(f).read_text(encoding='utf-8-sig').splitlines(), 1):
            if re.search(rx, l): print(f'{f}:{i}: {l.strip()[:110]}')
print('--- claims against code')
grep(r'JANITOR_INTERVAL *=', ['threads.py'])
grep(r'SYNC_DISPATCH_POOL\.submit\(', ['sync_engine/sync_ops.py'])
grep(r'ts = int\(time\.time|gsid = f', ['sync_engine/journal.py'])
grep(r'hashlib\.\w+\(', ['sync_engine/utils.py', 'sync_engine/sync_ops.py', 'sync_engine/apply_ops.py'])
grep(r'if granted > 0|_fb_(set|delete)\(f"Online_Servers', ['sync_engine/fleet_client.py', 'sync_engine/infra_stream.py'])
print('onDisconnect uses:', sum(bool(re.search('onDisconnect|on_disconnect', pathlib.Path(f).read_text(encoding='utf-8-sig'))) for v in src.values() for f in v))
