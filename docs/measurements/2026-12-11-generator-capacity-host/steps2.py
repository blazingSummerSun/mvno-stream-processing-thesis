"""Per-target summary of a generator log; skips t<10 s (warm-up) and the first 2 s after each rate change."""
import re, sys
from collections import defaultdict
pat = re.compile(r"t=(\d+)s target=(\d+)/s sent=(\d+)/s acked=(\d+)/s errors=(\d+) lag p50=(\d+)us p99=(\d+)us max=(\d+)us")
rows = [tuple(map(int, m.groups())) for m in map(pat.search, open(sys.argv[1])) if m]
steps, prev, since = defaultdict(list), None, 0
for t, target, sent, acked, err, p50, p99, mx in rows:
    since = since + 1 if target == prev else 0
    prev = target
    if t >= 10 and since >= 2:
        steps[target].append((sent, acked, p99, mx))
print(f"{'target':>7} {'n':>3} {'sent/s':>8} {'acked/s':>8} {'p99med':>7} {'p99max':>8} {'max':>8} (us)")
for target, r in sorted(steps.items()):
    p = sorted(x[2] for x in r)
    print(f"{target:>7} {len(r):>3} {sum(x[0] for x in r)/len(r):>8.0f} {sum(x[1] for x in r)/len(r):>8.0f} "
          f"{p[len(p)//2]:>7} {p[-1]:>8} {max(x[3] for x in r):>8}")
