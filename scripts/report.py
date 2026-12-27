"""Regenerate the benchmark table and chart from saved measurements."""
import json
from pathlib import Path

root = Path(__file__).resolve().parents[1]
bench = root / "benchmarks"
run = json.loads((bench / "linux.json").read_text())
rows = run["Rows"]
assert all(r["OK"] + r["Full"] + r["Unexpected"] == r["Planned"] for r in rows)
table = ["| Path | Offered/s | Completed/s | 503 | Other errors | p50 ms | p95 ms | p99 ms | Calls |",
         "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
for r in rows:
    table.append("| {Mode} | {OfferedRPS} | {SuccessfulRPS:.1f} | {Full} | {Unexpected} | "
                 "{P50ms:.3f} | {P95ms:.3f} | {P99ms:.3f} | {UpstreamCalls} |".format(**r))
(bench / "table.md").write_text("# Linux trial · five seconds per row\n\n" + "\n".join(table) + "\n")

svg = ['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 940 368" width="940" height="368">',
       '<title>Uncached completions and overload responses by offered rate</title>',
       '<rect width="940" height="368" rx="16" fill="#14272b"/>',
       '<g font-family="Segoe UI,Arial,sans-serif" fill="#f8f7f1">',
       '<text x="36" y="46" font-size="26" font-weight="bold">Where does the queue go?</text>',
       '<text x="36" y="76" fill="#c4d5d4" font-size="17">No waiting queue   /   8 slots   /   25 ms mock work   /   5 s per trial</text>',
       '<g font-size="15" fill="#c4d5d4"><text x="36" y="120">Offered / s</text>',
       '<text x="162" y="120">Completed requests</text><text x="870" y="120" text-anchor="end">HTTP 503</text></g>']
for idx, r in enumerate(r for r in rows if r["Mode"] == "bypass"):
    y = 142 + 46 * idx
    x = 162
    width = 550 * r["OK"] / 2500
    refused = 550 * r["Full"] / 2500
    svg += [f'<text x="36" y="{y+18}" font-size="18">{r["OfferedRPS"]}</text>',
            f'<rect x="{x}" y="{y}" width="{width}" height="22" fill="#71dec0"/>',
            f'<rect x="{x+width}" y="{y}" width="{refused}" height="22" fill="#ff9d69"/>',
            f'<text x="{x+width+refused+12}" y="{y+18}" font-size="17" fill="#71dec0">{r["OK"]:,}</text>',
            f'<text x="870" y="{y+18}" font-size="17" fill="#ffad80" text-anchor="end">{r["Full"]:,}</text>']
svg += ['<text x="36" y="344" fill="#c4d5d4" font-size="15">Linux loopback HTTP   ·   exact cache bypassed   ·   no model inference in this test</text>', '</g></svg>']
(root / "docs/capacity.svg").write_text("\n".join(svg) + "\n")
