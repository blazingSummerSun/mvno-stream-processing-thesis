"""Summarise a generator log per 30-s rate step: mean actual rate, worst 1-s p99 and max send lag."""
import re
import sys
from collections import defaultdict

pattern = re.compile(r"t=(\d+)s target=(\d+)/s sent=(\d+)/s acked=(\d+)/s errors=(\d+) "
                     r"lag p50=(\d+)us p99=(\d+)us max=(\d+)us")
steps = defaultdict(list)
for line in open(sys.argv[1]):
    m = pattern.search(line)
    if m:
        t, target, sent, acked, errors, p50, p99, mx = map(int, m.groups())
        if t % 30 in (0, 29):  # skip the seconds that straddle a step change
            continue
        steps[target].append((sent, acked, p99, mx))
print(f"{'target':>8} {'n':>3} {'sent/s':>9} {'acked/s':>9} {'p99 med':>8} {'p99 max':>8} {'max':>8}  (us)")
for target, rows in sorted(steps.items()):
    sent = sum(r[0] for r in rows) / len(rows)
    acked = sum(r[1] for r in rows) / len(rows)
    p99s = sorted(r[2] for r in rows)
    print(f"{target:>8} {len(rows):>3} {sent:>9.0f} {acked:>9.0f} {p99s[len(p99s) // 2]:>8} {p99s[-1]:>8} "
          f"{max(r[3] for r in rows):>8}")
