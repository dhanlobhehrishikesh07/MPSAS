"""A5 part 33: prints all text, tables, metadata and change flags of Word files. Usage: python audit/evidence/A5zh_docx.py FILE..."""
import zipfile,sys,re
import xml.etree.ElementTree as ET
W='{http://schemas.openxmlformats.org/wordprocessingml/2006/main}'
for p in sys.argv[1:]:
    z=zipfile.ZipFile(p); print('########',p)
    print('parts',[n for n in z.namelist()])
    flags={t:0 for t in('ins','del','vanish','comment','hyperlink','instrText','drawing')}
    for n in z.namelist():
        if not re.match(r'word/(document|header\d*|footer\d*|footnotes|endnotes|comments)\.xml|docProps/(core|app|custom)\.xml',n): continue
        r=ET.fromstring(z.read(n))
        for e in r.iter():
            t=e.tag.split('}')[-1]
            if t in flags: flags[t]+=1
        if n.startswith('docProps'): print('--',n,' | '.join(f"{e.tag.split('}')[-1]}={e.text}" for e in r.iter() if e.text and e.text.strip())); continue
        print('--',n)
        def para(x): return ''.join((e.text or '') if e.tag in(W+'t',W+'delText',W+'instrText') else ('\t' if e.tag==W+'tab' else '') for e in x.iter())
        body=r.find(W+'body'); body=r if body is None else body
        for c in body:
            if c.tag==W+'tbl':
                for tr in c.iter(W+'tr'): print('|'+' | '.join(' '.join(para(q) for q in tc.iter(W+'p')) for tc in tr.findall(W+'tc')))
            else:
                s=' '.join(para(q) for q in c.iter(W+'p'))
                if s.strip(): print(s)
    print('flags',flags)
    for n in z.namelist():
        if n.endswith('.rels'):
            for m in re.findall(r'Target="([^"]+)" TargetMode="External"',z.read(n).decode()): print('external',m)
