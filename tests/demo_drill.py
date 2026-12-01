#!/usr/bin/env python3
"""端到端演练：跨批兑付、按单查询、领取、失败回滚、账务写入量核对。

直接调用账务核心（不依赖 Flask），用独立临时 SQLite 文件，
可用 `python3 -I tests/demo_drill.py` 运行。
"""

from __future__ import annotations

import os
import sqlite3
import sys
import tempfile
import traceback

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import ledger  # noqa: E402
from app.ledger import LedgerError, cumulative_payable  # noqa: E402

PASS = 0
FAIL = 0


def check(name: str, got, want) -> None:
    global PASS, FAIL
    if got == want:
        PASS += 1
        print(f"  [PASS] {name}: {got}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name}: got={got!r}, want={want!r}")


def table_counts(conn: sqlite3.Connection) -> dict[str, int]:
    out = {}
    for t in ("vault_state", "redemption_orders", "sealed_batches", "claims"):
        out[t] = conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
    return out


def expect_error(name: str, fn, *args, **kw) -> None:
    global PASS, FAIL
    try:
        fn(*args, **kw)
    except LedgerError as e:
        PASS += 1
        print(f"  [PASS] {name}: 按预期拒绝（{e}）")
        return
    FAIL += 1
    print(f"  [FAIL] {name}: 应当拒绝但成功了")


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="vault-drill-")
    db_path = os.path.join(tmp, "drill.db")
    conn = ledger.connect(db_path)

    print("== 1. 建账与样例入队 ==")
    ledger.seed_sample(conn)
    st = ledger.require_state(conn)
    check("期初净资产", st["init_nav"], 1_000_003)
    check("期初总份额", st["init_shares"], 100_000)
    check("初始游标", st["redeem_global"], 0)
    check("初始待领余额", st["payable_balance"], 0)
    orders = ledger.list_orders(conn)
    check("订单数", len(orders), 3)
    check("队列份额区间",
          [(o["order_no"], o["locked_shares"]) for o in orders],
          [("A001", 30_000), ("A002", 50_000), ("A003", 20_000)])
    check("样例覆盖全部份额", sum(o["locked_shares"] for o in orders), 100_000)

    print("== 2. 输入校验（整数最小单位） ==")
    expect_error("非整数份额", ledger.register_order, conn, "X1", 1.5)  # type: ignore[arg-type]
    expect_error("零份额", ledger.register_order, conn, "X1", 0)
    expect_error("重复单号", ledger.register_order, conn, "A001", 1)
    expect_error("超出总份额", ledger.register_order, conn, "A004", 1)
    expect_error("负现金上限", ledger.seal_batch, conn, -1)
    before = table_counts(conn)

    print("== 3. 第一批封批：现金上限 200,000，单价 1000003/100000 ==")
    r1 = ledger.seal_batch(conn, 200_000)
    check("批1 批次号", r1["batch_no"], "B0001")
    check("批1 兑付份额", r1["shares_redeemed"], 20_000)
    check("批1 整批应付 floor", r1["payable"], 200_000)
    check("批1 不超现金上限", r1["payable"] <= 200_000, True)
    check("批1 多兑一份即超限",
          cumulative_payable(20_001, r1["price_nav"], r1["price_shares"]) > 200_000, True)
    check("批1 仅触达 A001", [o["order_no"] for o in r1["orders"]], ["A001"])
    check("批1 A001 应付", r1["orders"][0]["payable"], 200_000)
    st = ledger.require_state(conn)
    check("批1 游标", st["redeem_global"], 20_000)
    check("批1 有效份额", st["total_shares"], 80_000)
    check("批1 净资产划出", st["nav"], 800_003)
    check("批1 待领余额", st["payable_balance"], 200_000)
    after1 = table_counts(conn)
    check("封批只新增 1 行 batch", after1["sealed_batches"] - before["sealed_batches"], 1)
    check("vault_state 仍为单行", after1["vault_state"], 1)
    check("封批不写订单表", after1["redemption_orders"], before["redemption_orders"])
    check("封批不写领取表", after1["claims"], before["claims"])

    print("== 4. 按单查询：A001 末单未兑份额仍排队首 ==")
    m1 = ledger.order_metrics(conn, ledger.get_order(conn, "A001"))
    check("A001 未兑份额", m1["unredeemed_shares"], 10_000)
    check("A001 待领金额", m1["pending_total"], 200_000)
    check("A001 是队首", m1["is_head"], True)
    m2 = ledger.order_metrics(conn, ledger.get_order(conn, "A002"))
    check("A002 未兑份额", m2["unredeemed_shares"], 50_000)
    check("A002 待领为零（款未划出）", m2["pending_total"], 0)

    print("== 5. 失败封批：现金上限 0，整批应付为零，账面照旧 ==")
    snap = dict(conn.execute("SELECT * FROM vault_state WHERE id=1").fetchone())
    expect_error("零上限封批被拒", ledger.seal_batch, conn, 0)
    snap2 = dict(conn.execute("SELECT * FROM vault_state WHERE id=1").fetchone())
    check("失败后账面照旧", snap2, snap)
    check("失败不新增批次", table_counts(conn)["sealed_batches"], 1)

    print("== 6. 第二批封批：现金上限 350,000，新锁价 800003/80000 ==")
    r2 = ledger.seal_batch(conn, 350_000)
    check("批2 批次号", r2["batch_no"], "B0002")
    check("批2 锁价分子", r2["price_nav"], 800_003)
    check("批2 锁价分母", r2["price_shares"], 80_000)
    check("批2 兑付份额", r2["shares_redeemed"], 34_999)
    check("批2 整批应付", r2["payable"], 349_991)
    check("批2 应付不超上限", r2["payable"] <= 350_000, True)
    check("批2 多兑一份即超限",
          cumulative_payable(35_000, r2["price_nav"], r2["price_shares"]) > 350_000, True)
    check("批2 触达订单", [o["order_no"] for o in r2["orders"]], ["A001", "A002"])
    a1 = next(o for o in r2["orders"] if o["order_no"] == "A001")
    a2 = next(o for o in r2["orders"] if o["order_no"] == "A002")
    check("批2 A001 兑余股", a1["shares_redeemed"], 10_000)
    check("批2 A001 应付（前后累计之差）", a1["payable"], 100_000)
    check("批2 A002 部分兑", a2["shares_redeemed"], 24_999)
    check("批2 A002 应付（全局累计之差，floor残值归末单）", a2["payable"], 249_991)
    check("批2 两单应付之和=整批应付", a1["payable"] + a2["payable"], r2["payable"])
    st = ledger.require_state(conn)
    check("批2 游标", st["redeem_global"], 54_999)
    check("批2 有效份额", st["total_shares"], 45_001)
    check("批2 净资产", st["nav"], 450_012)
    check("批2 待领余额累计", st["payable_balance"], 549_991)

    print("== 7. 跨批后按单查询 ==")
    m1 = ledger.order_metrics(conn, ledger.get_order(conn, "A001"))
    check("A001 已兑清", (m1["redeemed_shares"], m1["unredeemed_shares"]), (30_000, 0))
    check("A001 累计应付跨批合计", m1["payable_total"], 300_000)
    check("A001 待领", m1["pending_total"], 300_000)
    m2 = ledger.order_metrics(conn, ledger.get_order(conn, "A002"))
    check("A002 未兑（仍排队首）", m2["unredeemed_shares"], 25_001)
    check("A002 待领", m2["pending_total"], 249_991)
    check("A002 是队首", m2["is_head"], True)

    print("== 8. 领取：只付已划出未领取的款 ==")
    expect_error("领取超过待领", ledger.claim, conn, "A001", 300_001)
    expect_error("A003 无款可领", ledger.claim, conn, "A003", 1)
    c1 = ledger.claim(conn, "A001", 50_000)
    check("领取1 返回", (c1["order_no"], c1["amount"]), ("A001", 50_000))
    ledger.claim(conn, "A001", 250_000)
    ledger.claim(conn, "A002", 100_000)
    st = ledger.require_state(conn)
    check("领取后待领余额", st["payable_balance"], 149_991)
    check("A001 已领清",
          ledger.order_metrics(conn, ledger.get_order(conn, "A001"))["pending_total"], 0)
    check("A002 剩余待领",
          ledger.order_metrics(conn, ledger.get_order(conn, "A002"))["pending_total"], 149_991)
    expect_error("A001 不能重复领", ledger.claim, conn, "A001", 1)
    check("领取产生 3 行流水", table_counts(conn)["claims"], 3)

    print("== 9. 第三批封批：上限极大，兑清队列全部剩余份额 ==")
    before3 = table_counts(conn)
    r3 = ledger.seal_batch(conn, 10**12)
    check("批3 兑付份额（兑清）", r3["shares_redeemed"], 45_001)
    check("批3 整批应付=剩余净资产", r3["payable"], 450_012)
    check("批3 触达 A002/A003", [o["order_no"] for o in r3["orders"]], ["A002", "A003"])
    st = ledger.require_state(conn)
    check("批3 净资产归零", st["nav"], 0)
    check("批3 有效份额归零", st["total_shares"], 0)
    check("批3 游标到顶", st["redeem_global"], 100_000)
    check("批3 待领余额累计", st["payable_balance"], 600_003)
    after3 = table_counts(conn)
    check("批3 仍只新增 1 行 batch", after3["sealed_batches"] - before3["sealed_batches"], 1)

    print("== 10. 全局守恒与按单应付 ==")
    all_m = {o["order_no"]: o for o in ledger.list_orders(conn)}
    # floor 残值按规则归各批最后触达单：
    # 批1 无残值；批2 残值 1 归末单 A002；批3 残值 1 归末单 A003
    check("A002 累计应付", all_m["A002"]["payable_total"], 500_002)
    check("A003 累计应付", all_m["A003"]["payable_total"], 200_001)
    total_payable = sum(o["payable_total"] for o in all_m.values())
    check("三单应付合计=期初净资产", total_payable, 1_000_003)
    total_claimed = sum(o["claimed_total"] for o in all_m.values())
    total_pending = sum(o["pending_total"] for o in all_m.values())
    check("已领+待领=应付合计", total_claimed + total_pending, total_payable)
    check("待领余额与按单待领一致", st["payable_balance"], total_pending)
    # 各批内逐单应付之和必须恰好等于该批整批应付（无残值丢失）
    for b in ledger.list_batches(conn):
        part_sum = 0
        for o in ledger.list_orders(conn):
            order_row = ledger.get_order(conn, o["order_no"])
            before, after = ledger.batch_positions(
                order_row["start_share"], order_row["end_share"],
                b["start_global"], b["end_global"])
            part_sum += (cumulative_payable(after, b["price_nav"], b["price_shares"])
                         - cumulative_payable(before, b["price_nav"], b["price_shares"]))
        check(f"批次 {b['batch_no']} 逐单应付之和=整批应付", part_sum, b["payable"])
    expect_error("兑清后再封批", ledger.seal_batch, conn, 10**12)

    print("== 11. 账务数据量不随批内申请笔数增长 ==")
    # 重建一个每批横跨多单的场景：10 个订单一批兑完，batch 表仍只增 1 行
    ledger.reset(conn, 10_000, 1_000)
    for i in range(10):
        ledger.register_order(conn, f"Q{i:02d}", 100)
    n_before = table_counts(conn)
    ledger.seal_batch(conn, 10**9)
    n_after = table_counts(conn)
    check("一批横跨10单仅1行批次", n_after["sealed_batches"] - n_before["sealed_batches"], 1)
    check("订单表行数不变", n_after["redemption_orders"], n_before["redemption_orders"])
    check("vault_state 恒为单行", n_after["vault_state"], 1)

    conn.close()
    print(f"\n结果：{PASS} 通过 / {FAIL} 失败；数据库文件 {db_path}")
    return 1 if FAIL else 0


def edge_cases() -> int:
    """补充边界：floor 阶梯、nav=0、上限整除、未登记部分不可兑、并发同库写入量。"""
    global PASS, FAIL
    print("\n== 12. 边界场景 ==")
    tmp = tempfile.mkdtemp(prefix="vault-edge-")
    c = ledger.connect(os.path.join(tmp, "edge.db"))

    # floor 阶梯：ceil 候选恰好落在上一级台阶，必须回退 1 步
    ledger.reset(c, 800_003, 80_000)
    ledger.register_order(c, "E1", 80_000)
    r = ledger.seal_batch(c, 350_000)
    check("阶梯场景兑付份额", r["shares_redeemed"], 34_999)
    check("阶梯场景应付不超限", r["payable"] <= 350_000, True)
    check("阶梯场景再多兑一份即超限",
          cumulative_payable(35_000, r["price_nav"], r["price_shares"]) > 350_000, True)
    check("阶梯场景取到最大可行份额",
          cumulative_payable(34_999 + 1, r["price_nav"], r["price_shares"]) > 350_000, True)

    # 上限恰好整除：应付可以顶满上限
    ledger.reset(c, 1_000, 100)
    ledger.register_order(c, "D1", 100)
    r = ledger.seal_batch(c, 250)
    check("整除上限兑付份额", r["shares_redeemed"], 25)
    check("整除上限应付顶满", r["payable"], 250)

    # 只登记部分份额：未登记份额不能被兑付
    ledger.reset(c, 1_000, 100)
    ledger.register_order(c, "P1", 40)
    r = ledger.seal_batch(c, 10**9)
    check("仅兑付已登记队列份额", r["shares_redeemed"], 40)
    st = ledger.require_state(c)
    check("未登记份额仍在账面", st["total_shares"], 60)
    expect_error("队列兑空后封批失败", ledger.seal_batch, c, 10**9)

    # nav = 0：应付恒 0，按“整批应付为零”拒绝，账面照旧
    ledger.reset(c, 0, 100)
    ledger.register_order(c, "Z1", 100)
    snap = dict(c.execute("SELECT * FROM vault_state WHERE id=1").fetchone())
    expect_error("零净资产封批拒绝", ledger.seal_batch, c, 10**9)
    check("零净资产账面照旧",
          dict(c.execute("SELECT * FROM vault_state WHERE id=1").fetchone()), snap)

    # 大整数不溢出（Python 任意精度；SQLite INTEGER 可达 2^63-1）
    ledger.reset(c, 9_000_000_000_000_000_000, 9_000_000_000)
    ledger.register_order(c, "BIG", 9_000_000_000)
    r = ledger.seal_batch(c, 4_500_000_000_000_000_000)
    check("大整数半数兑付", r["shares_redeemed"], 4_500_000_000)
    check("大整数应付", r["payable"], 4_500_000_000_000_000_000)

    c.close()
    print(f"边界场景：{PASS} 通过 / {FAIL} 失败（累计）")

    print("\n== 13. 兑付中途追加订单（FIFO 队尾拼接） ==")
    tmp2 = tempfile.mkdtemp(prefix="vault-mid-")
    c2 = ledger.connect(os.path.join(tmp2, "mid.db"))
    ledger.reset(c2, 1_000, 100)
    ledger.register_order(c2, "M1", 40)
    r = ledger.seal_batch(c2, 250)          # 兑掉 M1 的 25 份
    check("首批兑付25份", r["shares_redeemed"], 25)
    ledger.register_order(c2, "M2", 30)     # 游标=25，M2 应接在 M1 之后
    m1 = ledger.get_order(c2, "M1")
    m2 = ledger.get_order(c2, "M2")
    check("M1 区间", (m1["start_share"], m1["end_share"]), (0, 40))
    check("M2 接在 M1 之后", (m2["start_share"], m2["end_share"]), (40, 70))
    r = ledger.seal_batch(c2, 10**9)        # 兑清队列 45 份
    check("次批兑清队列剩余", r["shares_redeemed"], 45)
    check("M1 兑清", ledger.order_metrics(c2, m1)["unredeemed_shares"], 0)
    check("M2 兑清", ledger.order_metrics(c2, m2)["unredeemed_shares"], 0)
    expect_error("队列清空再封批", ledger.seal_batch, c2, 10**9)
    expect_error("份额已满拒绝再登记", ledger.register_order, c2, "M3", 31)
    ledger.register_order(c2, "M3", 30)     # 剩余恰好 30 份可登记
    check("M3 起点接在队尾", ledger.get_order(c2, "M3")["start_share"], 70)
    c2.close()

    return 1 if FAIL else 0


if __name__ == "__main__":
    try:
        rc = main()
        rc = edge_cases() or rc
        sys.exit(rc)
    except Exception:  # noqa: BLE001
        traceback.print_exc()
        sys.exit(2)
