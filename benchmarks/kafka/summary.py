"""E1 results per configuration: median of the runs, with the range of the throughput.

    python -m benchmarks.kafka.summary docs/results/kafka/e1_throughput.jsonl
"""
import json
import statistics
import sys

KEYS = ("partitions", "acks", "compression")


def table(rows):
    groups = {}
    for r in rows:
        groups.setdefault(tuple(r[k] for k in KEYS), []).append(r)
    out = []
    for key in sorted(groups, key=lambda k: (k[0], str(k[1]), k[2])):
        runs = groups[key]
        rates = [r["msg_per_s"] for r in runs]
        out.append({
            **dict(zip(KEYS, key)), "runs": len(runs),
            "msg_per_s": statistics.median(rates), "msg_per_s_min": min(rates), "msg_per_s_max": max(rates),
            "mb_per_s": statistics.median(r["mb_per_s"] for r in runs),
            "p99_ms": statistics.median(r["p99_ms"] for r in runs),
            # every run must find in the topic exactly the records it sent
            "count_ok": all(r["held"] == r["records"] for r in runs),
        })
    return out


def markdown(rows):
    lines = ["| P | acks | compression | runs | msg/s median (min–max) | MB/s | p99 ms | count ok |",
             "|---|---|---|---|---|---|---|---|"]
    for r in rows:
        lines.append(f"| {r['partitions']} | {r['acks']} | {r['compression']} | {r['runs']} | "
                     f"{r['msg_per_s']:,.0f} ({r['msg_per_s_min']:,.0f}–{r['msg_per_s_max']:,.0f}) | "
                     f"{r['mb_per_s']:.1f} | {r['p99_ms']:.0f} | {'yes' if r['count_ok'] else 'NO'} |")
    return "\n".join(lines)


def main():
    with open(sys.argv[1], encoding="utf-8") as f:
        rows = [json.loads(line) for line in f if line.strip()]
    print(markdown(table([r for r in rows if "msg_per_s" in r])))


if __name__ == "__main__":
    main()
