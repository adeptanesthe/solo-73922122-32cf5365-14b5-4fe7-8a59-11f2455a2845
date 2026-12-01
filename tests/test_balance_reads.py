#!/usr/bin/env python3
"""专项自测：单笔余额固定上限读量、封批后领取、超额整笔退回、旧账迁移、重置。

仅依赖 Python 标准库，可用 `python3 -I tests/test_balance_reads.py` 运行。

覆盖需求：
1. 一张赎回单分几千批兑完时，单笔余额读取的批次记录数有固定上限（≤2），
   索引定位不计入；EXPLAIN QUERY PLAN 证明定位走索引而非全表扫描。
2. 固定上限读法与“全批次扫描”旧口径在随机多单多批场景下逐单逐批等价。
3. 封批一生效，后续查单/核准领取立即计入新增应付；超额领取整笔退回
   （无流水、余额不变），并模拟并发竞争验证 SQL 级负余额守卫。
4. 封批账务写入量与批内单数无关（1 行 batch + 1 行 vault_state）。
5. 旧版 SQLite 账（无 payable_cum 列）可直接打开，自动迁移回填后口径不变，
   迁移后还能继续封批。
6. 重置后同单号按新账查询，旧流水/旧批次不残留。
"""

from __future__ import annotations

import os
import random
import sqlite3
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import ledger  # noqa: E402
from app.ledger import (  # noqa: E402
    BALANCE_BATCH_ROW_READ_CAP, LedgerError, batch_positions, cumulative_payable)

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


def table_counts(conn: sqlite3.Connection) -> dict[str, int]:
    return {t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
            for t in ("vault_state", "redemption_orders", "sealed_batches", "claims")}


# ---------------------------------------------------------------------------
# 读量计量连接：只统计对 sealed_batches 的访问
#   * SELECT id ...  → 纯索引定位（覆盖索引，只取 rowid）
#   * SELECT *  ...  → 真正读取批次记录（计入固定上限）
# ---------------------------------------------------------------------------

class _MeasuredCursor:
    def __init__(self, rows, lastrowid=None, rowcount=-1):
        self._rows, self._pos = rows, 0
        self.lastrowid, self.rowcount = lastrowid, rowcount

    def fetchone(self):
        if self._pos < len(self._rows):
            row = self._rows[self._pos]
            self._pos += 1
            return row
        return None

    def fetchall(self):
        rest = self._rows[self._pos:]
        self._pos = len(self._rows)
        return rest


class CountingConn(sqlite3.Connection):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.row_factory = sqlite3.Row
        self.reset_counters()

    def reset_counters(self) -> None:
        self.batch_row_reads = 0       # 读取的批次记录行数（SELECT *）
        self.batch_index_lookups = 0  # 纯索引定位次数（SELECT id）
        self.batch_statements = []

    def execute(self, sql, params=()):
        cur = super().execute(sql, params)
        if "sealed_batches" in sql:
            head = sql.lstrip().upper()
            if head.startswith("SELECT *"):
                rows = cur.fetchall()
                self.batch_row_reads += len(rows)
                self.batch_statements.append(("ROW", sql.strip()[:60]))
                return _MeasuredCursor(rows)
            if head.startswith("SELECT ID"):
                rows = cur.fetchall()
                self.batch_index_lookups += 1
                self.batch_statements.append(("INDEX", sql.strip()[:60]))
                return _MeasuredCursor(rows)
        return cur


def measured_connect(db_path: str) -> CountingConn:
    return sqlite3.connect(db_path, timeout=30, factory=CountingConn)


def brute_force_payable(conn: sqlite3.Connection, order: sqlite3.Row) -> int:
    """旧口径参照：全批次扫描，逐批 floor 之差求和。"""
    total = 0
    for b in conn.execute("SELECT * FROM sealed_batches ORDER BY seq").fetchall():
        before, after = batch_positions(
            order["start_share"], order["end_share"],
            b["start_global"], b["end_global"])
        total += (cumulative_payable(after, b["price_nav"], b["price_shares"])
                  - cumulative_payable(before, b["price_nav"], b["price_shares"]))
    return total


# ---------------------------------------------------------------------------
# 1. 几千批兑一单：固定上限读量 + 索引计划 + 新旧口径一致
# ---------------------------------------------------------------------------

def test_thousands_of_batches() -> None:
    print("== 1. 一单分 3000 批兑付：单笔余额批次读取固定上限 ==")
    tmp = tempfile.mkdtemp(prefix="vault-balance-")
    db_path = os.path.join(tmp, "big.db")
    conn = ledger.connect(db_path)
    ledger.reset(conn, init_nav=10**15, init_shares=100_000)
    ledger.register_order(conn, "L1", 90_000)
    ledger.register_order(conn, "L2", 10_000)  # 队尾，几千批只兑 L1，L2 不被触达

    n_batches = 3000
    for _ in range(n_batches):
        # 单价 10^10/份，上限 3×10^10 → 每批兑 3 份左右，3000 批后仍未兑清
        ledger.seal_batch(conn, 3 * 10**10)
    n_actual = table_counts(conn)["sealed_batches"]
    check("实际封批数", n_actual, n_batches)
    order = ledger.get_order(conn, "L1")

    # 1a. 计量连接上跑单笔余额
    mconn = measured_connect(db_path)
    mconn.reset_counters()
    m = ledger.order_metrics(mconn, order)
    check("余额读取批次记录行数 ≤ 固定上限",
          mconn.batch_row_reads <= BALANCE_BATCH_ROW_READ_CAP, True)
    check("余额读取批次记录行数恰好 2（首尾各 1 行）", mconn.batch_row_reads, 2)
    check("纯索引定位次数为 2", mconn.batch_index_lookups, 2)
    check("无全表扫描式批次语句",
          all("ORDER BY seq" not in sql for _, sql in mconn.batch_statements), True)
    check("order_metrics 回传读量", m["batch_rows_read"], 2)

    # 1b. EXPLAIN QUERY PLAN：定位必须走索引，不能是 SCAN
    for sql, params, idx in (
        ("SELECT id FROM sealed_batches WHERE end_global > ? "
         "ORDER BY end_global, id LIMIT 1", (0,), "idx_batches_end_global"),
        ("SELECT id FROM sealed_batches WHERE start_global < ? "
         "ORDER BY start_global DESC, id DESC LIMIT 1",
         (100_000,), "idx_batches_start_global"),
    ):
        plan = "\n".join(r[3] for r in mconn.execute("EXPLAIN QUERY PLAN " + sql, params))
        check(f"定位走索引 {idx}", idx in plan and "SCAN" not in plan, True)
    pk_plan = "\n".join(r[3] for r in mconn.execute(
        "EXPLAIN QUERY PLAN SELECT * FROM sealed_batches WHERE id IN (?, ?)", (1, 2)))
    check("按主键取批次行", "PRIMARY KEY" in pk_plan and "SCAN" not in pk_plan, True)

    # 1c. 与全批次扫描旧口径一致；且等于整批应付之和（单内全包含）
    expect_payable = sum(
        b["payable"] for b in conn.execute("SELECT * FROM sealed_batches").fetchall())
    check("固定上限读法应付 = 全扫描旧口径",
          m["payable_total"], brute_force_payable(conn, order))
    check("固定上限读法应付 = 各批整批应付之和", m["payable_total"], expect_payable)
    check("待领 = 应付 − 已领（未领取）", m["pending_total"], expect_payable)

    # 1d. 批次数再翻倍，读量不变
    for _ in range(n_batches):
        ledger.seal_batch(conn, 3 * 10**10)
    order = ledger.get_order(conn, "L1")
    mconn.reset_counters()
    m2 = ledger.order_metrics(mconn, order)
    check("6000 批时读取行数仍 ≤ 上限",
          mconn.batch_row_reads <= BALANCE_BATCH_ROW_READ_CAP, True)
    check("6000 批时口径仍一致",
          m2["payable_total"], brute_force_payable(conn, order))

    # 1e. 未被任何批次触达的订单：0 行批次记录、2 次索引定位
    o2 = ledger.get_order(conn, "L2")
    mconn.reset_counters()
    m_l2 = ledger.order_metrics(mconn, o2)
    check("未兑付订单读取 0 行批次记录", mconn.batch_row_reads, 0)
    check("未兑付订单应付为 0", m_l2["payable_total"], 0)
    conn.close()
    mconn.close()


# ---------------------------------------------------------------------------
# 2. 随机多单多批：固定上限读法与全扫描口径逐单等价
# ---------------------------------------------------------------------------

def test_random_equivalence() -> None:
    print("== 2. 随机多单多批：两种口径逐单等价（含中途领取） ==")
    rng = random.Random(20261201)
    tmp = tempfile.mkdtemp(prefix="vault-rand-")
    conn = ledger.connect(os.path.join(tmp, "rand.db"))
    ledger.reset(conn, init_nav=10**14, init_shares=50_000)

    n_orders = 8
    per = 50_000 // n_orders  # 8 单各 6250 份，锁满
    for i in range(n_orders):
        ledger.register_order(conn, f"R{i}", per)

    rounds = 0
    # 单价 2×10^9/份：上限对应每批约 1~20 份，200 步可产生 150+ 个小批次，
    # 让一张订单被几十到上百个批次切割；偶发大上限制造“整批跨多单”的场景。
    caps = [2 * 10**9, 5 * 10**9, 10**10, 2 * 10**10, 4 * 10**10, 10**13]
    for step in range(200):
        cap = rng.choice(caps)
        try:
            ledger.seal_batch(conn, cap)
            rounds += 1
        except LedgerError:
            pass  # 整批应付为 0 / 队列兑空
        # 每轮都对全部订单做两种口径比对
        for o_row in conn.execute("SELECT * FROM redemption_orders ORDER BY id").fetchall():
            bounded = ledger.order_payable_bounded(conn, o_row)
            check(f"step{step} 订单{o_row['order_no']} 读量≤上限",
                  bounded["batch_rows_read"] <= BALANCE_BATCH_ROW_READ_CAP, True)
            check(f"step{step} 订单{o_row['order_no']} 口径等价",
                  bounded["payable_total"], brute_force_payable(conn, o_row))
        # 偶发领取：只领待领，顺便核对 pending 与全局待领余额
        if step % 23 == 11:
            for o_row in conn.execute("SELECT * FROM redemption_orders ORDER BY id").fetchall():
                mm = ledger.order_metrics(conn, o_row)
                if mm["pending_total"] > 0:
                    take = rng.randint(1, mm["pending_total"])
                    ledger.claim(conn, o_row["order_no"], take)
                    break
    check("随机场景实际封批轮数 > 50", rounds > 50, True)

    # 守恒：各单应付之和 = 已划出总额 = 期初净资产 − 当前净资产
    st = ledger.require_state(conn)
    total_payable = sum(
        ledger.order_metrics(conn, o)["payable_total"]
        for o in conn.execute("SELECT * FROM redemption_orders").fetchall())
    check("各单应付之和=已划出净资产",
          total_payable, st["init_nav"] - st["nav"])
    conn.close()


# ---------------------------------------------------------------------------
# 3. 封批即入账、领取核准、超额整笔退回、SQL 守卫
# ---------------------------------------------------------------------------

def test_claim_after_seal() -> None:
    print("== 3. 封批生效即计入应付；超额领取整笔退回 ==")
    tmp = tempfile.mkdtemp(prefix="vault-claim-")
    conn = ledger.connect(os.path.join(tmp, "claim.db"))
    ledger.seed_sample(conn)

    before_balance = ledger.require_state(conn)["payable_balance"]
    r = ledger.seal_batch(conn, 200_000)
    st = ledger.require_state(conn)
    check("封批后全局待领增加新增应付",
          st["payable_balance"] - before_balance, r["payable"])
    m = ledger.order_metrics(conn, ledger.get_order(conn, "A001"))
    check("封批后查单立即计入新增应付", m["payable_total"], 200_000)
    check("封批后待领可领", m["pending_total"], 200_000)

    # 正常领取
    ok = ledger.claim(conn, "A001", 50_000)
    check("正常领取返回剩余待领", ok["pending_after"], 150_000)
    n_claims = table_counts(conn)["claims"]

    # 超额领取：业务校验拒绝，整笔退回（无流水、余额不变）
    balance_before = ledger.require_state(conn)["payable_balance"]
    expect_error("超待领 1 单位被拒", ledger.claim, conn, "A001", 150_001)
    check("超额领取不写流水", table_counts(conn)["claims"], n_claims)
    check("超额领取全局余额不变",
          ledger.require_state(conn)["payable_balance"], balance_before)

    # 模拟并发竞争：账面全局余额被别的事务扣到低于本单待领，
    # SQL 守卫必须让 UPDATE 0 行命中并整体回滚
    conn.execute("UPDATE vault_state SET payable_balance = 10 WHERE id = 1")
    conn.commit()
    expect_error("守卫拦截余额不足", ledger.claim, conn, "A001", 150_000)
    check("守卫拦截不写流水", table_counts(conn)["claims"], n_claims)
    check("守卫拦截后余额保持被竞争后的值",
          ledger.require_state(conn)["payable_balance"], 10)

    # 恢复后领清本单
    conn.execute("UPDATE vault_state SET payable_balance = ? WHERE id = 1",
                 (ledger.require_state(conn)["init_nav"] -
                  ledger.require_state(conn)["nav"],))
    conn.commit()
    ledger.claim(conn, "A001", 150_000)
    check("领清后本单待领为 0",
          ledger.order_metrics(conn, ledger.get_order(conn, "A001"))["pending_total"], 0)
    expect_error("领清后再领被拒", ledger.claim, conn, "A001", 1)
    conn.close()


# ---------------------------------------------------------------------------
# 4. 封批写入量与批内单数无关
# ---------------------------------------------------------------------------

def test_seal_write_volume() -> None:
    print("== 4. 一批横跨 200 单：封批写入量不随批内单数增长 ==")
    tmp = tempfile.mkdtemp(prefix="vault-write-")
    conn = ledger.connect(os.path.join(tmp, "write.db"))
    ledger.reset(conn, init_nav=10**12, init_shares=20_000)
    for i in range(200):
        ledger.register_order(conn, f"W{i:03d}", 100)
    before = table_counts(conn)
    r = ledger.seal_batch(conn, 10**18)  # 一批兑清全部 200 单
    after = table_counts(conn)
    check("sealed_batches 只增 1 行", after["sealed_batches"] - before["sealed_batches"], 1)
    check("订单表行数不变", after["redemption_orders"], before["redemption_orders"])
    check("vault_state 恒为单行", after["vault_state"], 1)
    check("一批触达 200 单", len(r["orders"]), 200)
    check("逐单应付之和=整批应付",
          sum(o["payable"] for o in r["orders"]), r["payable"])
    # 新批次自带前缀和
    check("新封批 payable_cum = 整批应付（首批）", r["payable_cum"], r["payable"])
    conn.close()


# ---------------------------------------------------------------------------
# 5. 旧版 SQLite 账直接打开：自动迁移 + 回填 + 继续封批
# ---------------------------------------------------------------------------

OLD_SCHEMA = """
CREATE TABLE vault_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    init_nav INTEGER NOT NULL, init_shares INTEGER NOT NULL,
    nav INTEGER NOT NULL, total_shares INTEGER NOT NULL,
    redeem_global INTEGER NOT NULL, payable_balance INTEGER NOT NULL
);
CREATE TABLE redemption_orders (
    id INTEGER PRIMARY KEY AUTOINCREMENT, order_no TEXT NOT NULL UNIQUE,
    locked_shares INTEGER NOT NULL, start_share INTEGER NOT NULL,
    end_share INTEGER NOT NULL, created_at TEXT NOT NULL
);
CREATE TABLE sealed_batches (
    id INTEGER PRIMARY KEY AUTOINCREMENT, batch_no TEXT NOT NULL UNIQUE,
    seq INTEGER NOT NULL, cash_cap INTEGER NOT NULL,
    price_nav INTEGER NOT NULL, price_shares INTEGER NOT NULL,
    start_global INTEGER NOT NULL, end_global INTEGER NOT NULL,
    payable INTEGER NOT NULL, nav_after INTEGER NOT NULL,
    shares_after INTEGER NOT NULL, created_at TEXT NOT NULL
);
CREATE TABLE claims (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id INTEGER NOT NULL REFERENCES redemption_orders(id),
    amount INTEGER NOT NULL, created_at TEXT NOT NULL
);
CREATE INDEX idx_orders_queue ON redemption_orders(start_share);
CREATE INDEX idx_claims_order ON claims(order_id);
"""


def test_legacy_migration() -> None:
    print("== 5. 旧 SQLite 账（无 payable_cum）原地迁移后直接使用 ==")
    tmp = tempfile.mkdtemp(prefix="vault-legacy-")
    db_path = os.path.join(tmp, "legacy.db")

    # 用旧版表结构手工造一本账（数值与 demo_drill 前两批一致）
    raw = sqlite3.connect(db_path)
    raw.executescript(OLD_SCHEMA)
    raw.execute("INSERT INTO vault_state VALUES (1, 1000003, 100000, 450012, 45001, 54999, 449991)")
    raw.executemany(
        "INSERT INTO redemption_orders (order_no, locked_shares, start_share, end_share, created_at) "
        "VALUES (?, ?, ?, ?, '2026-01-01T00:00:00+00:00')",
        [("A001", 30000, 0, 30000), ("A002", 50000, 30000, 80000),
         ("A003", 20000, 80000, 100000)])
    raw.executemany(
        "INSERT INTO sealed_batches (batch_no, seq, cash_cap, price_nav, price_shares, "
        "start_global, end_global, payable, nav_after, shares_after, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '2026-01-01T00:00:00+00:00')",
        [("B0001", 1, 200000, 1000003, 100000, 0, 20000, 200000, 800003, 80000),
         ("B0002", 2, 350000, 800003, 80000, 20000, 54999, 349991, 450012, 45001)])
    raw.execute("INSERT INTO claims (order_id, amount, created_at) VALUES (1, 100000, "
                "'2026-01-01T00:00:00+00:00')")
    raw.commit()
    cols_before = {r[1] for r in raw.execute("PRAGMA table_info(sealed_batches)")}
    check("旧账确实没有 payable_cum 列", "payable_cum" in cols_before, False)
    raw.close()

    # 直接用新版账务核心打开：自动迁移
    conn = ledger.connect(db_path)
    cols_after = {r["name"] for r in conn.execute("PRAGMA table_info(sealed_batches)")}
    check("迁移后补上 payable_cum 列", "payable_cum" in cols_after, True)
    indexes = {r[1] for r in conn.execute("PRAGMA index_list(sealed_batches)")}
    check("迁移后补齐两个定位索引",
          {"idx_batches_end_global", "idx_batches_start_global"} <= indexes, True)

    cums = [(r["seq"], r["payable"], r["payable_cum"])
            for r in conn.execute("SELECT seq, payable, payable_cum FROM sealed_batches ORDER BY seq")]
    check("前缀和回填 B0001", cums[0], (1, 200000, 200000))
    check("前缀和回填 B0002", cums[1], (2, 349991, 549991))

    # 迁移后固定上限读法与旧口径一致
    m1 = ledger.order_metrics(conn, ledger.get_order(conn, "A001"))
    check("迁移后 A001 累计应付", m1["payable_total"], 300000)
    check("迁移后 A001 已领保留", m1["claimed_total"], 100000)
    check("迁移后 A001 待领", m1["pending_total"], 200000)
    m2 = ledger.order_metrics(conn, ledger.get_order(conn, "A002"))
    check("迁移后 A002 累计应付", m2["payable_total"], 249991)
    m3 = ledger.order_metrics(conn, ledger.get_order(conn, "A003"))
    check("迁移后 A003 应付为 0", m3["payable_total"], 0)
    for o_row in conn.execute("SELECT * FROM redemption_orders").fetchall():
        check(f"迁移订单 {o_row['order_no']} 新旧口径一致",
              ledger.order_payable_bounded(conn, o_row)["payable_total"],
              brute_force_payable(conn, o_row))

    # 迁移后继续封批：新批次前缀和正确接续
    r3 = ledger.seal_batch(conn, 10**12)
    check("迁移后新批前缀和接续",
          r3["payable_cum"], 549991 + r3["payable"])
    check("迁移后新批应付=剩余净资产", r3["payable"], 450012)
    # 再次连接不重复迁移、数据原样
    conn.close()
    conn = ledger.connect(db_path)
    check("重连后批次数保持 3", table_counts(conn)["sealed_batches"], 3)
    conn.close()


# ---------------------------------------------------------------------------
# 6. 重置后同单号按新账查询
# ---------------------------------------------------------------------------

def test_reset_same_order_no() -> None:
    print("== 6. 重置后同单号按新账查询，旧批次/流水不残留 ==")
    tmp = tempfile.mkdtemp(prefix="vault-reset-")
    conn = ledger.connect(os.path.join(tmp, "reset.db"))
    ledger.seed_sample(conn)
    ledger.seal_batch(conn, 200_000)
    ledger.claim(conn, "A001", 12345)
    check("重置前 A001 有流水",
          ledger.order_metrics(conn, ledger.get_order(conn, "A001"))["claimed_total"], 12345)

    ledger.reset(conn, init_nav=999, init_shares=333)
    check("重置后批次清空", table_counts(conn)["sealed_batches"], 0)
    check("重置后流水清空", table_counts(conn)["claims"], 0)
    ledger.register_order(conn, "A001", 100)  # 同单号
    m = ledger.order_metrics(conn, ledger.get_order(conn, "A001"))
    check("同单号新账已领为 0", m["claimed_total"], 0)
    check("同单号新账应付为 0（未封批）", m["payable_total"], 0)
    check("同单号新账锁定份额", m["locked_shares"], 100)
    ledger.seal_batch(conn, 10**9)
    m = ledger.order_metrics(conn, ledger.get_order(conn, "A001"))
    check("同单号新账封批后按新价应付",
          m["payable_total"], cumulative_payable(100, 999, 333))
    conn.close()


def main() -> int:
    test_thousands_of_batches()
    test_random_equivalence()
    test_claim_after_seal()
    test_seal_write_volume()
    test_legacy_migration()
    test_reset_same_order_no()
    print(f"\n专项自测结果：{PASS} 通过 / {FAIL} 失败")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
