#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
流批对数：对比 ClickHouse 中 dws_sales_realtime（流）与 dws_sales_batch（批）在指定时间范围内的结果。
使用方式：
  python scripts/reconcile_stream_batch.py
  python scripts/reconcile_stream_batch.py --start "2026-03-14 00:00:00" --end "2026-03-15 00:00:00"
"""
import argparse
import subprocess
import sys

def run_clickhouse_query(query: str, with_header: bool = False, host: str = "demo-clickhouse") -> str:
    fmt = "TabSeparatedWithNames" if with_header else "TabSeparated"
    cmd = ["docker", "exec", "-i", host, "clickhouse-client", f"--format={fmt}"]
    r = subprocess.run(cmd, input=query, capture_output=True, text=True, timeout=30)
    if r.returncode != 0:
        raise RuntimeError(f"ClickHouse 查询失败: {r.stderr or r.stdout}")
    return r.stdout.strip()

def main():
    parser = argparse.ArgumentParser(description="流批 DWS 对数")
    parser.add_argument("--start", default="2026-03-14 00:00:00", help="窗口起始时间（含）")
    parser.add_argument("--end", default="2026-03-15 00:00:00", help="窗口结束时间（不含）")
    parser.add_argument("--tolerance", type=float, default=0.01, help="金额允许误差")
    args = parser.parse_args()

    # 时间范围：窗口起始在 [start, end) 内；过滤用 toDateTime64 兼容 String/DateTime64 列
    # 输出：category 用 coalesce(..., '(null)') 避免 NULL 不显示；时间直接输出原始字符串，避免 toDateTime64 解析错误导致 1970
    sql = (
        "SELECT "
        "coalesce(s.category, b.category, '(null)') AS category, "
        "coalesce(s.window_start, b.window_start, '') AS window_start, "
        "coalesce(s.window_end, b.window_end, '') AS window_end, "
        "coalesce(s.total_amount, 0) AS stream_amt, "
        "coalesce(b.total_amount, 0) AS batch_amt, "
        "coalesce(s.order_count, 0) AS stream_cnt, "
        "coalesce(b.order_count, 0) AS batch_cnt "
        "FROM (SELECT category, window_start, window_end, sum(total_amount) AS total_amount, sum(order_count) AS order_count "
        "FROM default.dws_sales_realtime FINAL "
        f"WHERE toDateTime64(window_start, 3) >= toDateTime64('{args.start}', 3) AND toDateTime64(window_start, 3) < toDateTime64('{args.end}', 3) "
        "GROUP BY category, window_start, window_end) s "
        "FULL OUTER JOIN (SELECT category, window_start, window_end, total_amount, order_count FROM default.dws_sales_batch "
        f"WHERE toDateTime64(window_start, 3) >= toDateTime64('{args.start}', 3) AND toDateTime64(window_start, 3) < toDateTime64('{args.end}', 3)) b "
        "ON s.category = b.category AND s.window_start = b.window_start AND s.window_end = b.window_end "
        f"WHERE abs(coalesce(s.total_amount, 0) - coalesce(b.total_amount, 0)) > {args.tolerance} "
        "OR coalesce(s.order_count, 0) != coalesce(b.order_count, 0)"
    )
    try:
        out = run_clickhouse_query(sql, with_header=True)
    except Exception as e:
        print(f"执行失败: {e}", file=sys.stderr)
        sys.exit(1)

    lines = [ln.strip() for ln in out.strip().splitlines() if ln.strip()]
    # TabSeparatedWithNames：第一行是表头，之后是数据
    if len(lines) <= 1:
        print(f"[OK] 流批对数通过（时间范围 {args.start} ~ {args.end}）")
        return

    print(f"[MISMATCH] 以下窗口流与批不一致（时间范围 {args.start} ~ {args.end}）：", file=sys.stderr)
    for ln in lines:
        print(ln, file=sys.stderr)
    print("提示：若 category/时间为空或异常，请确认已按文档重建 ClickHouse 表（String 列）并重新跑流、批；对数时间范围需与跑批一致。", file=sys.stderr)
    sys.exit(2)

if __name__ == "__main__":
    main()
