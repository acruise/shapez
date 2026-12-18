import random, uuid
from collections import Counter
random.seed(7)
def gt(docs):
    c=Counter(k for d in docs for k in d); occ=sum(c.values()); f1=sum(1 for v in c.values() if v==1)
    return f1/occ, len(c)
def show(name, docs):
    m,u=gt(docs); print(f"{name:40s} distinct={u:5d} GoodTuring-missing-mass={m:.3f} -> {'MAP' if m>0.5 else 'RECORD' if m<0.1 else 'AMBIG'}")
n=1000
for w in [16,64,65,200]: show(f"wide record W={w}", [[f"m{k}" for k in range(w)] for _ in range(n)])
for p,d in [(20,4),(40,8),(100,5)]: show(f"sparse record pool={p} per-doc={d}", [random.sample(range(p),d) for _ in range(n)])
for nn in [3,5,10,50]: show(f"uuid map n={nn}, 2/doc", [[uuid.uuid4().hex for _ in range(2)] for _ in range(nn)])
show("country-keyed 12 vocab 3/doc", [random.sample(range(12),3) for _ in range(n)])
# zipfian user-id map: heavy hitters recur
ids=[f"u{i}" for i in range(100000)]; w=[1/(i+1) for i in range(100000)]
show("zipf user-id map 3/doc n=1000", [random.choices(ids,weights=w,k=3) for _ in range(n)])
show("sparse record pool=500 per-doc=5 n=100", [random.sample(range(500),5) for _ in range(100)])
