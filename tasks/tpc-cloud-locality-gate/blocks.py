import sys
m=[list(map(float,l.split())) for l in open(sys.argv[1]) if l.strip()]
n=len(m); g=[]
for i in range(n):
    near=frozenset(j for j in range(n) if j==i or max(m[i][j],m[j][i])<380)
    if near not in g: g.append(near)
print(sys.argv[1].split('/')[-1], [f"{min(s)}-{max(s)}({len(s)})" for s in sorted(g,key=min)])
