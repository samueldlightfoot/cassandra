import re,glob,sys,collections
# Usage: tabulate.py <glob prefix e.g. hop-500000> <arm,arm,...>
prefix, arms = sys.argv[1], sys.argv[2].split(',')
rows=collections.defaultdict(list)
for d in sorted(glob.glob(prefix+'-*')):
    arm=d[len(prefix)+1:].rsplit('-r',1)[0]; L=open(d+'/summary.txt').read().splitlines()
    for i,l in enumerate(L):
        m=re.match(r'offered=(\d+)',l)
        if not m: continue
        g=lambda k,s: (float(re.search(k+r'=([0-9.]+)',s).group(1)) if re.search(k+r'=([0-9.]+)',s) else float('nan'))
        pr=L[i+1]; ra=L[i+3]
        rows[(arm,int(m.group(1)))].append(dict(dl=g('delivered',l),cores=g('cass_cores',l),p50=g('p50',l),p99=g('p99',l),p999=g('p999',l),err=g('errors',l),
            cyc=g('cycles',pr),ins=g('instructions',pr),cs=g('context-switches',pr),ext=g('ext_cache_local',pr),intc=g('int_cache',pr),inl=g('CqlInlineReads',ra)))
rates=sorted({k[1] for k in rows})
print(f"{'arm':8}{'rate':>6} {'delivered':>15}{'cyc/read':>16}{'ins/read':>16}{'ctxsw':>7}{'ext':>9}{'cores':>11}{'p50':>11}{'p99':>13}{'p999':>13}{'err':>12}")
for arm in arms:
    for rate in rates:
        r=rows.get((arm,rate),[]); f=lambda k,fmt: '/'.join(fmt%x[k] for x in r)
        if r: print(f"{arm:8}{rate//1000:>5}k {f('dl','%d'):>15}{f('cyc','%d'):>16}{f('ins','%d'):>16}{f('cs','%d'):>7}{f('ext','%d'):>9}{f('cores','%.1f'):>11}{f('p50','%.2f'):>11}{f('p99','%.2f'):>13}{f('p999','%.1f'):>13}{f('err','%d'):>12}")
