#!/usr/bin/env python3
"""SOL whale scan + monitoring workflow.

Step 1 (scan): pull TraderSpy open SOL positions, keep rows whose normalized
notional (abs(size) * current SOL reference price) is > 500,000 USDT.
Step 2 (monitor): re-check every tracked whale at aligned cycle boundaries
(30m = :00/:30 of each hour; 2h/4h/8h at minute 00 of even hours). Hyperliquid
wallets are checked against the official Hyperliquid API; Binance/OKX/Bybit
accounts are matched in the TraderSpy positions feed by trader id.
Step 3 (report): regenerate README.md (detail tables), data/whale_positions.md,
data/whale_registry.json and append one line to data/monitoring_history.jsonl.

Stdlib only. Optional env: TSPY_API_KEY (TraderSpy REST API key).
"""

import argparse
import json
import os
import statistics
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
THRESHOLD = 500_000
UA = "sol-coin-whale-monitor/1.0"
TSPY_BASE = "https://api.traderspy.app/v1"
HL_INFO = "https://api.hyperliquid.xyz/info"


# ---------------------------------------------------------------- http helpers
def http_json(url, payload=None, headers=None, retries=4):
    data = json.dumps(payload).encode() if payload is not None else None
    hdrs = {"User-Agent": UA, "Accept": "application/json"}
    if payload is not None:
        hdrs["Content-Type"] = "application/json"
    if headers:
        hdrs.update(headers)
    last_err = None
    for attempt in range(retries):
        req = urllib.request.Request(url, data=data, headers=hdrs,
                                     method="POST" if payload is not None else "GET")
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", "replace")[:500]
            last_err = f"HTTP {e.code}: {body}"
            wait = 3 * (attempt + 1)
            if e.code == 429:
                import re
                m = re.search(r"Retry in (\d+)s", body)
                wait = min(int(m.group(1)) + 2, 65) if m else 20
            time.sleep(wait)
        except Exception as e:  # noqa: BLE001 - retry then fail loudly
            last_err = str(e)
            time.sleep(3 * (attempt + 1))
    raise RuntimeError(f"GET/POST failed {url}: {last_err}")


# ------------------------------------------------------------------- alignment
def aligned(dt):
    return dt.replace(minute=0 if dt.minute < 30 else 30, second=0, microsecond=0)


def due_intervals(at, force):
    if force == "all":
        return ["30m", "2h", "4h", "8h"]
    if force != "auto":
        return [force]
    out = ["30m"]
    if at.minute == 0:
        if at.hour % 2 == 0:
            out.append("2h")
        if at.hour % 4 == 0:
            out.append("4h")
        if at.hour % 8 == 0:
            out.append("8h")
    return out


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def fmt_usdt(x):
    return f"{x:,.2f}" if isinstance(x, (int, float)) else str(x)


def fmt_num(x):
    if isinstance(x, float) and x == int(x):
        return f"{int(x):,}"
    return f"{x:,.2f}" if isinstance(x, (int, float)) else str(x)


# --------------------------------------------------------------- data sources
def hl_sol_mark():
    meta = http_json(HL_INFO, {"type": "metaAndAssetCtxs"})
    universe, ctxs = meta[0]["universe"], meta[1]
    idx = next(i for i, a in enumerate(universe) if a["name"] == "SOL")
    return float(ctxs[idx]["markPx"])


def hl_position(addr, mark):
    st = http_json(HL_INFO, {"type": "clearinghouseState", "user": addr})
    for ap in st.get("assetPositions", []):
        p = ap["position"]
        if p["coin"] == "SOL":
            szi = float(p["szi"])
            lev = p.get("leverage") or {}
            return {
                "side": "LONG" if szi > 0 else "SHORT",
                "size": abs(szi),
                "mark_price": mark,
                "leverage": lev.get("value"),
                "unrealized_pnl": float(p.get("unrealizedPnl", 0) or 0),
                "notional_usdt": round(abs(szi) * mark, 2),
            }
    return None


def tspy_feed(key):
    """All open SOL positions from TraderSpy. Returns (rows_by_key, total_rows)."""
    headers = {"Authorization": f"Bearer {key}"}
    by_key, offset, total = {}, 0, 0
    for _ in range(12):  # safety cap
        url = (f"{TSPY_BASE}/smart-money/positions?symbol=SOL&status=open"
               f"&source=all&limit=50&offset={offset}")
        page = http_json(url, headers=headers)
        rows = page.get("data") or []
        total = (page.get("pagination") or {}).get("total", total)
        for r in rows:
            src = str(r.get("source", "")).lower()
            tid = str(r.get("topTraderId", ""))
            if src and tid:
                by_key[(src, tid.lower() if src == "hyperliquid" else tid)] = r
        offset += len(rows)
        if not rows or not (page.get("pagination") or {}).get("hasMore"):
            break
        time.sleep(1)
    return by_key, total


def feed_row_to_position(r, ref):
    size = abs(float(r.get("size") or 0))
    return {
        "side": str(r.get("side") or "").upper(),
        "size": size,
        "mark_price": r.get("markPrice"),
        "leverage": r.get("leverage"),
        "unrealized_pnl": r.get("unrealizedPnl"),
        "notional_usdt": round(size * ref, 2),
    }


# ---------------------------------------------------------------------- files
def load_json(path, default):
    return json.loads(path.read_text()) if path.exists() else default


def load_history():
    p = DATA / "monitoring_history.jsonl"
    if not p.exists():
        return []
    return [json.loads(ln) for ln in p.read_text().splitlines() if ln.strip()]


def key_of(exchange, account_id):
    ex = str(exchange).lower()
    return (ex, str(account_id).lower() if ex == "hyperliquid" else str(account_id))


def write_outputs(snapshot, registry, history):
    DATA.mkdir(exist_ok=True)
    (DATA / "whale_registry.json").write_text(
        json.dumps(registry, indent=2, ensure_ascii=False) + "\n")
    with open(DATA / "monitoring_history.jsonl", "w") as f:
        for line in history:
            f.write(json.dumps(line, ensure_ascii=False) + "\n")

    accts = registry["accounts"]
    total = registry["aggregate_notional_usdt"]
    md = []
    md.append("# SOL 永续合约巨鲸持仓名单\n")
    md.append(f"- 生成时间（对齐）：{snapshot['aligned_time']}（周期 {'、'.join(snapshot['intervals_due'])}）")
    md.append(f"- 参考 SOL 价格：{registry['threshold']['reference_price_usdt']} USDT"
              f"（{registry['threshold']['reference_price_source']}）")
    md.append(f"- 门槛：名义价值 = 数量 × 参考价 **> {THRESHOLD:,} USDT**；当前达标 **{len(accts)} 条**"
              f"（多头 {registry['long_position_rows']}、空头 {registry['short_position_rows']}），"
              f"合计约 **{fmt_usdt(total)} USDT**。\n")
    md.append("> 本表由 GitHub Actions 工作流自动生成，请勿手工编辑；监测明细见仓库根目录 README.md。\n")
    md.append("| 交易所 | 钱包地址 / Trader ID | 方向 | 数量 (SOL) | 参考价 (USDT) | 名义价值 (USDT) | 杠杆 | 未实现盈亏 (USDT) | 首次发现 | 最后确认 |")
    md.append("|---|---|---:|---:|---:|---:|---:|---:|---|---|")
    for a in accts:
        side = "多" if a["side"] == "LONG" else "空"
        md.append(f"| {a['exchange']} | `{a['account_id']}` | {side} | {fmt_num(a['size'])} "
                  f"| {a['reference_price_usdt']} | {fmt_usdt(a['notional_usdt'])} "
                  f"| {a.get('leverage') if a.get('leverage') is not None else '-'}x "
                  f"| {fmt_usdt(a.get('unrealized_pnl')) if a.get('unrealized_pnl') is not None else '-'} "
                  f"| {a['first_seen']} | {a['last_seen']} |")
    md.append("\n> 地址类型与口径 caveats 见 README.md；名义价值统一按参考 SOL 价格计算，不再使用逐行陈旧标记价。")
    (DATA / "whale_positions.md").write_text("\n".join(md) + "\n")

    write_readme(snapshot, registry, history)


def latest_for_interval(history, tag):
    for snap in reversed(history):
        if tag in snap.get("intervals_due", []):
            return snap
    return None


def write_readme(snapshot, registry, history):
    accts = registry["accounts"]
    ref = registry["threshold"]["reference_price_usdt"]
    out = []
    out.append("# sol_coin\n")
    out.append("## SOL 永续合约巨鲸监测\n")
    out.append("本仓库由 GitHub Actions 工作流自动维护：扫描 SOL 永续合约巨鲸持仓，"
               "按对齐的周期时间监测入选巨鲸，并把当前列表、周期快照与变化明细以表格形式写入本文件（README）。\n")
    out.append("## 工作流说明（GitHub Actions）\n")
    out.append("| 步骤 | 内容 |")
    out.append("|---|---|")
    out.append(f"| 1. 扫描巨鲸 | 从 TraderSpy 智能钱持仓列表拉取全部 SOL 未平仓持仓，"
               f"名义价值 = 数量 × 当前参考 SOL 价格（约 {ref} USDT），**> {THRESHOLD:,} USDT** 入选表格 |")
    out.append("| 2. 建立监测 | 对表格中每个巨鲸按周期复核当前 SOL 仓位（Hyperliquid 用官方 API，Binance/OKX 用 TraderSpy 持仓列表按 Trader ID 匹配），记录数量/名义价值变化 |")
    out.append("| 3. 写入 README | 每次运行时重新生成本文件：当前列表、周期快照、变化明细、已移除归档 |")
    out.append("")
    out.append("周期时间规整到整数时间（UTC）：**30 分钟**周期在每个小时的 `:00` 与 `:30`（即每小时的一半）；"
               "**2 小时 / 4 小时 / 8 小时**周期在 `:00` 且整点小时数整除相应周期时运行。"
               "实际 cron 设为每小时 `:07/:37` 以避开整点高峰的延迟/丢弃，脚本会把实际时间向下规整到最近的 30 分钟边界后记账。\n")
    out.append("| 周期 | 对齐时刻（UTC） | Cron (UTC) |")
    out.append("|---|---|---|")
    out.append("| 30m | 每小时 :00、:30 | `7,37 * * * *`（触发后规整到整半点） |")
    out.append("| 2h | 偶数整点 :00 | `0 */2 * * *` |")
    out.append("| 4h | 4 的倍数整点 :00 | `0 */4 * * *` |")
    out.append("| 8h | 8 的倍数整点 :00 | `0 */8 * * *` |")
    out.append("")
    out.append("说明：仓库有两个工作流——手动触发工作流 `whale-monitor.yml`"
               "（可在 Actions 页面或用 scripts/trigger_workflow.py 手动触发）与定时工作流 "
               "`whale-monitor-schedule.yml`（每 30 分钟在 :00/:30 自动执行）。脚本按对齐时间判断哪些较长周期同时到期，"
               "避免同一点并发提交冲突。8 小时的边界同时包含 30m/2h/4h/8h 四个标签。\n")

    out.append("## 当前巨鲸列表\n")
    out.append(f"- 生成时间（对齐）：{snapshot['aligned_time']}；参考 SOL 价格：{ref} USDT；"
               f"门槛 > {THRESHOLD:,} USDT；达标 **{len(accts)} 条**"
               f"（多头 {registry['long_position_rows']}、空头 {registry['short_position_rows']}），"
               f"名义价值合计约 **{fmt_usdt(registry['aggregate_notional_usdt'])} USDT**。\n")
    out.append("| # | 交易所 | 钱包地址 / Trader ID | 方向 | 数量 (SOL) | 名义价值 (USDT) | 杠杆 | 未实现盈亏 (USDT) | 首次发现 | 最后确认 |")
    out.append("|---:|---|---|---:|---:|---:|---:|---:|---|---|")
    for i, a in enumerate(accts, 1):
        side = "多" if a["side"] == "LONG" else "空"
        lev = f"{a['leverage']}x" if a.get("leverage") is not None else "-"
        pnl = fmt_usdt(a["unrealized_pnl"]) if a.get("unrealized_pnl") is not None else "-"
        out.append(f"| {i} | {a['exchange']} | `{a['account_id']}` | {side} | {fmt_num(a['size'])} "
                   f"| {fmt_usdt(a['notional_usdt'])} | {lev} | {pnl} | {a['first_seen']} | {a['last_seen']} |")
    out.append("")

    out.append("## 监测周期快照（每个周期最近一次）\n")
    out.append("| 周期 | 快照时间（对齐，UTC） | 参考价 (USDT) | 巨鲸数 | 名义价值合计 (USDT) | 扫描记录数 | 新增 | 移除 |")
    out.append("|---|---|---:|---:|---:|---:|---:|---|")
    for tag in ["30m", "2h", "4h", "8h"]:
        snap = latest_for_interval(history, tag)
        if snap is None:
            out.append(f"| {tag} | 暂无 | - | - | - | - | - | - |")
        else:
            s = snap["summary"]
            out.append(f"| {tag} | {snap['aligned_time']} | {snap['ref_price_sol']['price']} "
                       f"| {s['current_whales']} | {fmt_usdt(s['total_notional_usdt'])} "
                       f"| {snap['scan']['feed_rows']} | {len(s['new'])} | {len(s['removed'])} |")
    out.append("")

    out.append("## 最近变化明细\n")
    events = [e for snap in history for e in snap.get("events", [])]
    if not events:
        out.append("暂无变化记录（基线建立后开始记录）。\n")
    else:
        out.append("| 时间（对齐，UTC） | 周期 | 交易所 | 账户 | 事件 | 变化前数量 | 变化后数量 | 变化前名义价值 (USDT) | 变化后名义价值 (USDT) |")
        out.append("|---|---|---|---|---|---:|---:|---:|---:|")
        for e in events[-20:][::-1]:
            out.append(f"| {e['time']} | {'、'.join(e['intervals'])} | {e['exchange']} | `{e['account_id']}` "
                       f"| {e['type']} | {fmt_num(e['before_size'])} | {fmt_num(e['after_size'])} "
                       f"| {fmt_usdt(e['before_notional'])} | {fmt_usdt(e['after_notional'])} |")
        out.append("")

    removed = registry.get("removed_accounts", [])
    out.append("## 已移除账户归档\n")
    if not removed:
        out.append("暂无。\n")
    else:
        out.append("| 移除时间（对齐，UTC） | 交易所 | 账户 | 方向 | 数量 (SOL) | 移除时名义价值 (USDT) | 原因 |")
        out.append("|---|---|---|---:|---:|---:|---|")
        for r in removed[-20:][::-1]:
            out.append(f"| {r['removed_at']} | {r['exchange']} | `{r['account_id']}` | {r['side']} "
                       f"| {fmt_num(r['size'])} | {fmt_usdt(r['notional_usdt'])} | {r['reason']} |")
        out.append("")

    out.append("## 数据文件\n")
    out.append("- 当前巨鲸表格（精简版）：[data/whale_positions.md](data/whale_positions.md)")
    out.append("- 机器可读登记数据：[data/whale_registry.json](data/whale_registry.json)")
    out.append("- 每次监测快照明细（JSONL，每行一次运行）：[data/monitoring_history.jsonl](data/monitoring_history.jsonl)")
    out.append("- 工作流脚本：[scripts/monitor_whales.py](scripts/monitor_whales.py)\n")

    out.append("## 口径与注意事项\n")
    out.append("- 名义价值统一按运行时的参考 SOL 价格（Hyperliquid 标记价）计算：`数量 × 参考价`；"
               "不再使用 TraderSpy 逐行返回的标记价格，因为部分 Binance 记录的标记价明显陈旧（曾出现 75–104 USDT）。")
    out.append("- Hyperliquid 账户 ID 是钱包地址，用官方 API 复核仓位；Binance/OKX 是 TraderSpy 的 Trader ID，"
               "在持仓列表中按 `source + topTraderId` 匹配。个别 Hyperliquid 地址可能不在 TraderSpy 列表中，仍以官方 API 为准保留。")
    out.append("- 未实现盈亏为接口返回值（Hyperliquid 为官方值，其余为 TraderSpy 值），仅供参考。")
    out.append("- GitHub Actions 定时任务在高峰期可能延迟或被丢弃；脚本按对齐边界记账，延迟不会把记录写到奇怪的时间点。")
    out.append("- 公开仓库的定时工作流在 60 天无活动时可能被 GitHub 自动停用；本仓库每次运行都会提交数据，正常情况下持续有效。")
    out.append(f"\n_本文件由 `scripts/monitor_whales.py` 自动生成（最近运行字符串 {snapshot['aligned_time']}），请勿手工编辑。_")
    (ROOT / "README.md").write_text("\n".join(out) + "\n")


# ------------------------------------------------------------------------ main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["auto", "all", "scan", "monitor"], default="auto")
    ap.add_argument("--force-interval", choices=["auto", "all", "30m", "2h", "4h", "8h"], default="auto")
    args = ap.parse_args()

    now_env = os.environ.get("MONITOR_NOW_ISO")
    now = datetime.fromisoformat(now_env.replace("Z", "+00:00")) if now_env else datetime.now(timezone.utc)
    at = aligned(now)
    intervals = due_intervals(at, args.force_interval)
    mode = "all" if args.mode == "auto" else args.mode
    at_iso = iso(at)
    tspy_key = os.environ.get("TSPY_API_KEY", "")

    existing = load_json(DATA / "whale_registry.json", {"accounts": [], "removed_accounts": []})
    tracked = {key_of(a["exchange"], a["account_id"]): a for a in existing.get("accounts", [])}
    removed_archive = {key_of(a["exchange"], a["account_id"]): a
                       for a in existing.get("removed_accounts", [])}
    history = load_history()
    prev_accounts = {}
    if history:
        for e in history[-1].get("accounts", []):
            prev_accounts[key_of(e["exchange"], e["account_id"])] = e

    # reference price
    try:
        ref = hl_sol_mark()
        ref_source = "Hyperliquid markPx"
    except Exception as e:  # noqa: BLE001
        print(f"warn: HL mark failed ({e}); ref will come from TraderSpy feed", file=sys.stderr)
        ref, ref_source = None, "TraderSpy feed median (fallback)"

    feed, feed_total = {}, 0
    if tspy_key and mode in ("all", "scan", "monitor"):
        feed, feed_total = tspy_feed(tspy_key)
    if ref is None:
        marks = [float(r["markPrice"]) for r in feed.values()
                 if r.get("markPrice") and 10 < float(r["markPrice"]) < 1000]
        ref = round(statistics.median(marks), 4) if marks else 0.0
    print(f"aligned={at_iso} intervals={intervals} mode={mode} ref={ref} ({ref_source}) "
          f"feed_rows={feed_total} tracked_before={len(tracked)}")

    # ---- step 1: scan qualifiers from feed
    scan_qualified = {}
    if mode in ("all", "scan") and feed:
        for k, r in feed.items():
            pos = feed_row_to_position(r, ref)
            if pos["notional_usdt"] > THRESHOLD:
                scan_qualified[k] = (k[0], r.get("topTraderId"), pos)

    # ---- step 2: monitor tracked whales
    evaluated = {}   # key -> detail (status, position...)
    universe = {}    # key -> account dict for registry
    if mode in ("all", "monitor"):
        for k, old in tracked.items():
            ex, aid = old["exchange"], old["account_id"]
            pos, status = None, None
            if ex == "hyperliquid":
                try:
                    pos = hl_position(aid, ref)
                except Exception as e:  # noqa: BLE001
                    print(f"warn: HL check failed {aid}: {e}", file=sys.stderr)
                status = "qualified" if pos and pos["notional_usdt"] > THRESHOLD else \
                    ("below_threshold" if pos else "closed_or_not_found")
                time.sleep(0.2)
            elif feed:
                r = feed.get(k)
                if r:
                    pos = feed_row_to_position(r, ref)
                    status = "qualified" if pos["notional_usdt"] > THRESHOLD else "below_threshold"
                else:
                    status = "closed_or_not_found"
            else:
                status = "unverified_no_tspkey"
                pos = {"side": old.get("side", ""), "size": old.get("size", 0),
                       "mark_price": old.get("mark_price"), "leverage": old.get("leverage"),
                       "unrealized_pnl": old.get("unrealized_pnl"),
                       "notional_usdt": round(float(old.get("size", 0)) * ref, 2)}
            evaluated[k] = {"exchange": ex, "account_id": aid, "status": status,
                            "side": pos["side"] if pos else old.get("side", ""),
                            "size": pos["size"] if pos else 0,
                            "notional_usdt": pos["notional_usdt"] if pos else 0}
            if status in ("qualified", "unverified_no_tspkey") and pos:
                universe[k] = {
                    "exchange": ex, "account_id": aid, "side": pos["side"], "size": pos["size"],
                    "mark_price": pos.get("mark_price"), "reference_price_usdt": ref,
                    "leverage": pos.get("leverage"), "unrealized_pnl": pos.get("unrealized_pnl"),
                    "notional_usdt": pos["notional_usdt"],
                    "first_seen": old.get("first_seen", at_iso), "last_seen": at_iso,
                    "status": "qualified" if status == "qualified" else "unverified_no_tspkey",
                }

    # ---- merge scan discoveries (step 1)
    if mode in ("all", "scan"):
        for k, (ex, aid, pos) in scan_qualified.items():
            if k not in universe:
                old = tracked.get(k, {})
                universe[k] = {
                    "exchange": ex, "account_id": aid, "side": pos["side"], "size": pos["size"],
                    "mark_price": pos.get("mark_price"), "reference_price_usdt": ref,
                    "leverage": pos.get("leverage"), "unrealized_pnl": pos.get("unrealized_pnl"),
                    "notional_usdt": pos["notional_usdt"],
                    "first_seen": old.get("first_seen", at_iso), "last_seen": at_iso,
                    "status": "qualified",
                }
                evaluated.setdefault(k, {"exchange": ex, "account_id": aid, "status": "qualified",
                                         "side": pos["side"], "size": pos["size"],
                                         "notional_usdt": pos["notional_usdt"]})

    # ---- removals (tracked but not in universe)
    removed_now = []
    for k, old in tracked.items():
        if k in universe:
            continue
        det = evaluated.get(k, {})
        reason = {"below_threshold": "低于门槛", "closed_or_not_found": "已平仓/持仓列表中无此账户"}.get(
            det.get("status", ""), "不在本次达标列表中")
        removed_now.append(k)
        removed_archive[k] = {
            "exchange": old["exchange"], "account_id": old["account_id"], "side": det.get("side", old.get("side", "")),
            "size": det.get("size", 0), "mark_price": old.get("mark_price"),
            "reference_price_usdt": ref, "notional_usdt": det.get("notional_usdt", 0),
            "removed_at": at_iso, "reason": reason,
        }
    for k in universe:
        removed_archive.pop(k, None)

    accounts_sorted = sorted(universe.values(), key=lambda a: a["notional_usdt"], reverse=True)
    registry = {
        "schema_version": 3,
        "purpose": "SOL perpetual whale positions tracked by GitHub Actions (normalized notional)",
        "threshold": {"metric": "position_notional_usdt_normalized", "operator": ">",
                      "value": THRESHOLD, "reference_price_usdt": ref,
                      "reference_price_source": ref_source},
        "notional_calculation": "abs(size) * reference_price_usdt",
        "scan_date": at_iso[:10],
        "scan_scope": {"symbol": "SOL", "status": "open", "exchanges": ["binance", "hyperliquid", "bybit", "okx"],
                       "records_scanned": feed_total},
        "qualifying_position_rows": len(accounts_sorted),
        "long_position_rows": sum(1 for a in accounts_sorted if a["side"] == "LONG"),
        "short_position_rows": sum(1 for a in accounts_sorted if a["side"] == "SHORT"),
        "aggregate_notional_usdt": round(sum(a["notional_usdt"] for a in accounts_sorted), 2),
        "caveats": [
            "Notional uses one normalized reference SOL price per run for every venue; per-row TraderSpy mark prices are stale for some Binance rows and are not used for the threshold.",
            "Hyperliquid account_id values are wallet addresses checked via the official Hyperliquid API; Binance/OKX identifiers are TraderSpy trader IDs matched in the positions feed.",
            "unrealized_pnl is copied from the source response and is not realized profit or loss.",
            "Aligned cycle times: timestamps are floored to the nearest :00/:30 (UTC) boundary; 2h/4h/8h cycles fire at minute 00 when the hour is divisible by the cycle.",
        ],
        "accounts": accounts_sorted,
        "removed_accounts": sorted(removed_archive.values(), key=lambda a: a["removed_at"]),
    }

    # ---- events vs previous snapshot
    events = []
    for k, a in universe.items():
        prev = prev_accounts.get(k)
        if prev is None:
            events.append({"time": at_iso, "intervals": intervals, "exchange": a["exchange"],
                           "account_id": a["account_id"], "type": "NEW", "before_size": 0,
                           "after_size": a["size"], "before_notional": 0, "after_notional": a["notional_usdt"]})
        else:
            if prev.get("side") and a["side"] != prev["side"]:
                events.append({"time": at_iso, "intervals": intervals, "exchange": a["exchange"],
                               "account_id": a["account_id"], "type": "SIDE_CHANGE",
                               "before_size": prev.get("size", 0), "after_size": a["size"],
                               "before_notional": prev.get("notional_usdt", 0),
                               "after_notional": a["notional_usdt"]})
            elif abs(float(a["size"]) - float(prev.get("size", 0))) > 1e-9:
                events.append({"time": at_iso, "intervals": intervals, "exchange": a["exchange"],
                               "account_id": a["account_id"], "type": "SIZE_CHANGE",
                               "before_size": prev.get("size", 0), "after_size": a["size"],
                               "before_notional": prev.get("notional_usdt", 0),
                               "after_notional": a["notional_usdt"]})
    for k in removed_now:
        prev = prev_accounts.get(k, {})
        old = tracked[k]
        events.append({"time": at_iso, "intervals": intervals, "exchange": old["exchange"],
                       "account_id": old["account_id"], "type": "REMOVED",
                       "before_size": prev.get("size", old.get("size", 0)),
                       "after_size": evaluated.get(k, {}).get("size", 0),
                       "before_notional": prev.get("notional_usdt", old.get("notional_usdt", 0)),
                       "after_notional": evaluated.get(k, {}).get("notional_usdt", 0)})

    snapshot = {
        "aligned_time": at_iso, "intervals_due": intervals, "mode": mode,
        "ref_price_sol": {"price": ref, "source": ref_source},
        "scan": {"feed_rows": feed_total, "feed_available": bool(feed)},
        "summary": {
            "tracked_before": len(tracked),
            "scan_qualified": len(scan_qualified),
            "current_whales": len(accounts_sorted),
            "long": registry["long_position_rows"], "short": registry["short_position_rows"],
            "total_notional_usdt": registry["aggregate_notional_usdt"],
            "new": [f"{a['exchange']}:{a['account_id']}" for a in accounts_sorted
                    if key_of(a['exchange'], a['account_id']) not in tracked],
            "removed": [f"{tracked[k]['exchange']}:{tracked[k]['account_id']}" for k in removed_now],
        },
        "accounts": sorted(evaluated.values(), key=lambda e: (-(e["notional_usdt"] or 0), e["exchange"], e["account_id"])),
        "events": events,
    }

    # idempotent per aligned slot: replace a snapshot with the same aligned_time
    if history and history[-1].get("aligned_time") == at_iso:
        history[-1] = snapshot
    else:
        history.append(snapshot)

    write_outputs(snapshot, registry, history)
    print(json.dumps({"summary": snapshot["summary"], "events": len(events)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
