"""把新跑批的“现券语料_业务可感知解析结果.xlsx”按之前的表结构（列名、列序、汇总表行）重新输出。
用法：python relabel_spot_business_excel.py <新文件> <旧模板> <输出>"""
import sys
from openpyxl import load_workbook
new_p, old_p, out_p = sys.argv[1:4]
old = load_workbook(old_p)
new = load_workbook(new_p)
SHEET = '业务可感知解析结果'
def header_row(ws):
    for i in range(1, 10):
        vals = [c.value for c in ws[i]]
        if sum(v is not None for v in vals) >= 8:
            return i
    raise SystemExit('header not found')
wo, wn = old[SHEET], new[SHEET]
ho, hn = header_row(wo), header_row(wn)
old_hdr = [c.value for c in wo[ho]]
new_hdr = [c.value for c in wn[hn]]
key = lambda s: (s or '').split('\n')[-1].strip()
old_keys, new_keys = [key(x) for x in old_hdr], [key(x) for x in new_hdr]
assert set(old_keys) == set(new_keys), (set(old_keys) ^ set(new_keys))
if old_keys != new_keys:
    raise SystemExit(f'column order differs: {old_keys} vs {new_keys}')
changed = []
for j, (o, n) in enumerate(zip(old_hdr, new_hdr), 1):
    if o != n:
        wn.cell(row=hn, column=j).value = o
        changed.append((n.replace('\n', '/'), o.replace('\n', '/')))
# 汇总表：列出新旧行差异，便于说明
so, sn = old['跑批统计汇总'], new['跑批统计汇总']
ro = [tuple(c.value for c in r[:2]) for r in so.iter_rows()]
rn = [tuple(c.value for c in r[:2]) for r in sn.iter_rows()]
extra = [r for r in rn if r not in ro and (r[1] is not None)]
new.save(out_p)
print('renamed headers:', changed)
print('summary rows only in new (first col, second col):')
for r in extra:
    print('  ', r)
print('saved', out_p, 'data rows', wn.max_row - hn)
