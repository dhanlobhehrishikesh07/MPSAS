"""A5 part 37: words in each Word guide that differ from its Markdown twin. Usage: python audit/evidence/A5zl_compare.py"""
import zipfile, re, difflib, glob, html
import xml.etree.ElementTree as ET
W='{http://schemas.openxmlformats.org/wordprocessingml/2006/main}'
A='docs/archive/local-copy-2026-12-28/files/'
PAIRS=[('*Section5_RootCause*','section5-rootcause'),('*Section6_Split*','section6-split'),
       ('*Section7_Split*','section7-split'),('*Section7F*','section7f-elasticworkerpool')]
def words(s): return re.findall(r'[A-Za-z0-9_]+(?:\.[0-9]+)*',s)
for d,m in PAIRS:
    r=ET.fromstring(zipfile.ZipFile(glob.glob(A+d+'.docx')[0]).read('word/document.xml'))
    a=words('\n'.join(''.join(e.text or '' for e in p.iter(W+'t')) for p in r.iter(W+'p')))
    b=words(html.unescape(re.sub(r'</?(table|colgroup|col|tbody|thead|tr|td|th|p|strong|em|ol|ul|li|br|blockquote|code|pre|a|span|div)\b[^>]*>',' ',open(f'docs/history/guides/{m}-developer-guide.md',encoding='utf-8').read())))
    s=difflib.SequenceMatcher(None,a,b,autojunk=False)
    print('=====',m,'docx words',len(a),'md words',len(b),'ratio',round(s.ratio(),4))
    for t,i,j,k,l in s.get_opcodes():
        if t!='equal': print(f'  {t}: docx[{" ".join(a[i:j])[:300]}] md[{" ".join(b[k:l])[:300]}]')
