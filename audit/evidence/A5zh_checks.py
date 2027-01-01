"""A5 part 33: throttling statements and warnings of the function-diagram files. Level: reading.
Run from the repository root: python audit/evidence/A5zh_checks.py > audit/evidence/A5zh-results.txt"""
import ast,re,html,glob,pathlib,sys,io,contextlib,xml.etree.ElementTree as ET
# --- distinct box texts of the five files
import html,re,glob,pathlib,xml.etree.ElementTree as ET,collections
A='docs/archive/local-copy-2026-12-28/XML/'
fs=sorted(glob.glob(A+'*VISUAL_MASTER*.drawio'))+['docs/diagrams/visual-master/visual-master.drawio','docs/diagrams/visual-master/visual-master.svg']
def clean(s):
    s=re.sub(r'<br\s*/?>|</div>|</p>|</li>',' / ',s or '')
    return ' '.join(html.unescape(re.sub(r'<[^>]+>','',s)).split())
seen={}
for i,p in enumerate(fs):
    b=pathlib.Path(p).read_text(encoding='utf-8')
    if p.endswith('.svg'):
        r=ET.fromstring(b); t=[]
        for e in r.iter():
            if e.tag.endswith('foreignObject'):
                s=ET.tostring(e,encoding='unicode')
                s=re.sub(r'<(\w+:)?br[^>]*>',' / ',s)
                t.append(' '.join(html.unescape(re.sub(r'<[^>]+>','',s)).split()))
    else:
        m=ET.fromstring(b).find('diagram').find('mxGraphModel')
        if m is None:
            import base64,zlib,urllib.parse as U
            m=ET.fromstring(U.unquote(zlib.decompress(base64.b64decode(ET.fromstring(b).find('diagram').text),-15).decode()))
        t=[clean(e.get('value') if e.tag=='mxCell' else e.get('label')) for e in m.iter() if e.tag in('mxCell','object','UserObject')]
    t=[x for x in t if x]
    print(i,p,len(t),len(set(t)),file=sys.stdout)
    for x in t:
        k=re.sub(r'[\s/]+','',x)
        seen.setdefault(k,[x,set()])[1].add(i)

lines=[f'#{n} [{"".join(map(str,sorted(f)))}] {x}' for n,(k,(x,f)) in enumerate(seen.items())]
print('distinct box texts',len(lines),'with warning sign',sum('⚠' in l for l in lines))
import ast,sys,pathlib,re,glob
def strip(t):
    for n in ast.walk(t):
        b=getattr(n,'body',None)
        if isinstance(b,list) and b and isinstance(b[0],ast.Expr) and isinstance(b[0].value,ast.Constant) and isinstance(b[0].value.value,str):
            n.body=b[1:] or [ast.Pass()]
    # drop log calls
    class D(ast.NodeTransformer):
        def visit_Expr(s,n):
            v=n.value
            if isinstance(v,ast.Call) and isinstance(v.func,ast.Attribute) and v.func.attr in('debug','info','section'): return ast.Pass()
            if isinstance(v,ast.Call) and getattr(v.func,'id','') in('debug','info','section'): return ast.Pass()
            return n
    return D().visit(t)
def code(n): 
    s=ast.unparse(strip(n)); return '\n'.join(l.replace('    ',' ') for l in s.split('\n') if l.strip()!='pass')
def load(f): return ast.parse(pathlib.Path(f).read_text(encoding='utf-8-sig'))

defs={}
for f in glob.glob('**/*.py',recursive=True):
    if f.startswith(('audit','tests','docs')): continue
    def walk(n,pre=''):
        for c in ast.iter_child_nodes(n):
            if isinstance(c,(ast.FunctionDef,ast.ClassDef)):
                if isinstance(c,ast.FunctionDef): defs.setdefault((f,pre+c.name),c); walk(c,'')
                else: walk(c,c.name+'.')
            else: walk(c,pre)
    walk(load(f))
boxes=[]
for l in lines:
    m=re.match(r'#(\d+) \[\d+\] (.*?) ([\w/]+\.py):(\d+)\b(.*)',l.strip())
    if m: boxes.append(m.groups())
def find(name,file):
    base=name.split('(')[0].replace(' [nested]','').strip()
    parts=base.split('.')
    c=[(f,k) for f,k in defs if f.endswith(file.split('/')[-1]) and (k==base or k==parts[-1] or k==base.replace('_pid_lock.','').replace('_icl_bridge.',''))]
    if not c and len(parts)>1: c=[(f,k) for f,k in defs if f.endswith(file.split('/')[-1]) and k.split('.')[-1]==parts[-1]]
    return c

print('--- box heading parameters that differ from the code')
_buf=io.StringIO()
with contextlib.redirect_stdout(_buf):
 for i,head,file,line,rest in boxes:
     c=find(head,file)
     if not c: print('NOFUNC',i,head,file); continue
     n=defs[c[0]]; a=n.args
     real=[x.arg for x in a.posonlyargs+a.args if x.arg not in('self','cls')]+(['*'+a.vararg.arg] if a.vararg else [])+[x.arg for x in a.kwonlyargs]+(['**'+a.kwarg.arg] if a.kwarg else [])
     m=re.search(r'\((.*)\)',head)
     if not m: continue
     box=[p.strip() for p in m[1].split(',') if p.strip()]
     dots='...' in box; box=[p for p in box if p!='...']
     req=real[:len(real)-len(a.defaults)] if not a.kwarg else real
     bad=[p for p in box if p not in real]
     order=[p for p in box if p in real]
     miss=[p for p in req if p not in box]
     if bad or (miss and not dots) or order!=[p for p in real if p in order]:
         print(i,head,'| real',real,'| unknown',bad,'missing required',miss if not dots else [])
 
_v=[l for l in _buf.getvalue().splitlines() if not l.startswith('NOFUNC') and not l.startswith('197 ')]
print('\n'.join(_v));print('function boxes with wrong parameters:',len(_v))
print('--- global-state boxes: name or file not found at module level')
import ast,glob,re
sites={}
for f in glob.glob('**/*.py',recursive=True):
    if f.startswith(('audit','tests','docs')): continue
    t=ast.parse(open(f,encoding='utf-8-sig').read())
    for n in t.body:
        for a in ([n] if not isinstance(n,(ast.If,ast.Try)) else n.body):
            tg=a.targets if isinstance(a,ast.Assign) else [a.target] if isinstance(a,ast.AnnAssign) else []
            for x in tg:
                if isinstance(x,ast.Name): sites.setdefault(x.id,[]).append(f)
for l in lines:
    n=int(l[1:l.index(' ')])
    if not(45<n<=112 or 640<=n<=647): continue
    body=l.split('] ',1)[1]
    names=re.findall(r'\b_*[A-Z][A-Z0-9_]{3,}\b|\b_[a-z][a-z0-9_]{3,}\b',body)
    files=re.findall(r'[\w/]+\.py',body)
    for nm in names:
        s=sites.get(nm)
        if not s: print(n,nm,'NOT module-level',files)
        elif files and not any(x.endswith(fl) for x in s for fl in files): print(n,nm,'defined in',s,'box says',files)

print('--- throttling-related arrows of visual-master.drawio')
import xml.etree.ElementTree as ET,re,html
m=ET.parse('docs/diagrams/visual-master/visual-master.drawio').getroot().find('diagram').find('mxGraphModel')
def c(s): return ' '.join(html.unescape(re.sub(r'<[^>]+>',' ',s or '')).split())
V={};E=[]
for e in m.iter():
    if e.tag in('object','UserObject'):
        x=e.find('mxCell'); V[e.get('id')]=c(e.get('label')); 
        if x is not None and x.get('edge')=='1': E.append((x.get('source'),x.get('target'),c(e.get('label'))))
    elif e.tag=='mxCell' and e.get('id'):
        V[e.get('id')]=c(e.get('value'))
        if e.get('edge')=='1': E.append((e.get('source'),e.get('target'),c(e.get('value'))))
def short(i):
    t=V.get(i,'?'); t=t.split('────')[0]; return re.sub(r' [\w/]+\.py:\d+','',t)[:48].strip(' /')
rx=re.compile(r'throttle_monitor|fleet_client|gate\.py|calibration|worker_pool|Gate\b|Gate\.|_gate|Pool|POOL|SEMAPHORE|lane|LANE|quota|QUOTA|lease|cooldown|_current_|velocity|_adjust|report_chunk|record_file|completion|LOCAL_|_run_tick|resize|headroom|probe|BASELINE|breach|FLEET|HUGE|huge|wait_delay|ElasticWorker')
seen=set()
for s,t,l in E:
    a,b=V.get(s,''),V.get(t,'')
    if rx.search(a.split('────')[0]+b.split('────')[0]+l):
        k=(short(s),short(t),l)
        if k not in seen: seen.add(k); print(f'{k[0]} > {k[1]} : {l}')
print('TOTAL',len(seen),'of',len(E))

print('--- callers used in the judgements')
for rx in [r'write_global_cooldown\(',r'compute_resume_delay\(',r'set_status\(',r'_adjust_velocity\(',r'_current_lanes\b',r'FLEET_POOL_KEY\b',r'\.acquire\(\)']:
    print('##',rx)
    for f in glob.glob('**/*.py',recursive=True):
        if f.startswith(('audit','docs')):continue
        for i,l in enumerate(pathlib.Path(f).read_text(encoding='utf-8-sig').splitlines(),1):
            if re.search(rx,l) and not l.strip().startswith('#'):print(f'{f}:{i}: {l.strip()[:100]}')
