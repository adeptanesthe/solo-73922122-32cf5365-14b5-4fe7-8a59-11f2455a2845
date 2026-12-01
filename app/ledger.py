"""代币金库离线演练 —— 账务核心（仅依赖 Python 标准库）。

设计约定
========
1. 金额、份额全部使用各自的最小单位，全程整数；不使用浮点。
2. 封批价格不是存成一个数，而是以「封批前净资产 / 封批前总份额」的分数
   (price_nav / price_shares) 原样保存，任何应付额都按
   floor(累计份额 * 净资产 / 总份额) 现场重算，避免小数误差。
3. 全局只维护一个已兑付份额游标 redeem_global（账务状态单行）。订单按 FIFO
   排队，登记顺序即队首顺序；订单不单独记账，账务数据量与批内申请笔数无关：
   每封一批只新增 1 行 batch 记录、更新 1 行 vault_state；领取时新增 claim 行
   （领取是批后动作，不属于封批账务）。
4. 任一订单在某批中的应付额 = 办理该单之后的累计应付 − 办理该单之前的累计应付。
   累计应付只在“本批累计兑付份额”这一条序列（零点为批起点）上 floor 一次，
   单内不二次 floor；故各单应付之和恒等于整批应付，floor 零头归本批最后触达单。
   全局兑付游标停在末单中间时，该单未兑份额自然继续排在队首。
"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Iterator


class LedgerError(Exception):
    """业务校验失败（调用方应当原样把消息展示给操作员）。"""


SCHEMA = """
CREATE TABLE IF NOT EXISTS vault_state (
    id                INTEGER PRIMARY KEY CHECK (id = 1),
    init_nav          INTEGER NOT NULL,   -- 期初净资产（金额最小单位）
    init_shares       INTEGER NOT NULL,   -- 总份额（份额最小单位）
    nav               INTEGER NOT NULL,   -- 当前净资产
    total_shares      INTEGER NOT NULL,   -- 当前有效总份额（已兑份额已注销）
    redeem_global     INTEGER NOT NULL,   -- 全局累计已兑付份额游标
    payable_balance   INTEGER NOT NULL    -- 已划出但尚未被领取的应付款
);

CREATE TABLE IF NOT EXISTS redemption_orders (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    order_no      TEXT NOT NULL UNIQUE,
    locked_shares INTEGER NOT NULL,           -- 登记的已锁份额
    start_share   INTEGER NOT NULL,           -- 队列起始全局份额位置
    end_share     INTEGER NOT NULL,           -- 队列结束全局份额位置（不含）
    created_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sealed_batches (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_no        TEXT NOT NULL UNIQUE,
    seq             INTEGER NOT NULL,
    cash_cap        INTEGER NOT NULL,         -- 本批现金上限
    price_nav       INTEGER NOT NULL,         -- 锁价分子：封批前净资产
    price_shares    INTEGER NOT NULL,         -- 锁价分母：封批前总份额
    start_global    INTEGER NOT NULL,         -- 本批兑付前的全局游标
    end_global      INTEGER NOT NULL,         -- 本批兑付后的全局游标
    payable         INTEGER NOT NULL,         -- 本批整批应付（向下取整结果）
    nav_after       INTEGER NOT NULL,         -- 划款后的净资产
    shares_after    INTEGER NOT NULL,         -- 注销后的总份额
    created_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS claims (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id    INTEGER NOT NULL REFERENCES redemption_orders(id),
    amount      INTEGER NOT NULL,
    created_at  TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_orders_queue
    ON redemption_orders(start_share);
CREATE INDEX IF NOT EXISTS idx_claims_order
    ON claims(order_id);
"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def connect(db_path: str) -> sqlite3.Connection:
    # timeout：单 worker 多线程下写锁等待，避免演练操作偶发 database is locked
    conn = sqlite3.connect(db_path, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 30000")
    conn.executescript(SCHEMA)
    return conn


@contextmanager
def transaction(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def _state(conn: sqlite3.Connection) -> sqlite3.Row | None:
    return conn.execute("SELECT * FROM vault_state WHERE id = 1").fetchone()


def require_state(conn: sqlite3.Connection) -> sqlite3.Row:
    row = _state(conn)
    if row is None:
        raise LedgerError("金库尚未初始化，请先填写期初净资产和总份额。")
    return row


# ---------------------------------------------------------------------------
# 初始化 / 重置 / 演练样例
# ---------------------------------------------------------------------------

def reset(conn: sqlite3.Connection, init_nav: int, init_shares: int) -> None:
    """清空全部账册并以期初数据重新建账。"""
    if not isinstance(init_nav, int) or not isinstance(init_shares, int):
        raise LedgerError("净资产和份额必须是最小单位整数。")
    if init_nav < 0 or init_shares <= 0:
        raise LedgerError("期初净资产须为非负整数，总份额须为正整数。")
    with transaction(conn):
        conn.execute("DELETE FROM claims")
        conn.execute("DELETE FROM sealed_batches")
        conn.execute("DELETE FROM redemption_orders")
        conn.execute("DELETE FROM vault_state")
        conn.execute(
            "INSERT INTO vault_state "
            "(id, init_nav, init_shares, nav, total_shares, redeem_global, payable_balance) "
            "VALUES (1, ?, ?, ?, ?, 0, 0)",
            (init_nav, init_shares, init_nav, init_shares),
        )


def seed_sample(conn: sqlite3.Connection) -> None:
    """内置演练样例：净资产 1,000,003 / 份额 100,000，三单锁满全部份额。

    取这组数字是为了让单价不是整数（10.00003），
    从而能演练 floor 取整在跨批次时的差异。
    """
    reset(conn, init_nav=1_000_003, init_shares=100_000)
    with transaction(conn):
        for order_no, shares in (("A001", 30_000), ("A002", 50_000), ("A003", 20_000)):
            register_order(conn, order_no, shares)


# ---------------------------------------------------------------------------
# 订单登记
# ---------------------------------------------------------------------------

def register_order(conn: sqlite3.Connection, order_no: str, locked_shares: int) -> dict[str, Any]:
    st = require_state(conn)
    order_no = (order_no or "").strip()
    if not order_no:
        raise LedgerError("单号不能为空。")
    if not isinstance(locked_shares, int) or locked_shares <= 0:
        raise LedgerError("已锁份额必须是正整数（最小单位）。")
    # 新订单排在兑付游标之后的队尾：队尾位置 = max(游标, 现存订单最大末端)。
    row = conn.execute(
        "SELECT COALESCE(MAX(end_share), 0) AS e FROM redemption_orders"
    ).fetchone()
    start_share = max(st["redeem_global"], row["e"])
    end_share = start_share + locked_shares
    if end_share > st["init_shares"]:
        raise LedgerError(
            f"登记后队列总份额 {end_share} 超过金库总份额 {st['init_shares']}，拒绝登记。"
        )
    try:
        with transaction(conn):
            cur = conn.execute(
                "INSERT INTO redemption_orders "
                "(order_no, locked_shares, start_share, end_share, created_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (order_no, locked_shares, start_share, end_share, _now()),
            )
    except sqlite3.IntegrityError:
        raise LedgerError(f"单号 {order_no} 已存在。")
    return {"order_id": cur.lastrowid, "start_share": start_share, "end_share": end_share}


# ---------------------------------------------------------------------------
# 封批
# ---------------------------------------------------------------------------

def cumulative_payable(redeemed: int, price_nav: int, price_shares: int) -> int:
    """累计应付额 = floor(本批累计兑付份额 * 批价)。

    批价以分数 price_nav / price_shares 保存，分子分母一次整除，杜绝浮点误差。
    """
    if redeemed <= 0:
        return 0
    return redeemed * price_nav // price_shares


def batch_positions(order_start: int, order_end: int,
                    batch_start: int, batch_end: int) -> tuple[int, int]:
    """订单边界在“本批累计兑付份额序列”（零点=批起点）上的前后位置。

    位置 = clamp(订单区间, 批次边界) − 批起点。订单与批次不相交时前后位置相等，
    下游 floor 之差自然为 0；相交时 floor 只在本批全局序列上发生一次，
    各单应付之和恒等于整批应付，floor 残值归本批最后一个触达单。
    """
    before = max(0, min(order_end, max(order_start, batch_start)) - batch_start)
    after = max(0, min(order_end, max(order_start, batch_end)) - batch_start)
    return before, after


def seal_batch(conn: sqlite3.Connection, cash_cap: int, batch_no: str | None = None) -> dict[str, Any]:
    """封批：从队首开始在现金上限内尽量多兑整数份额，并完成账务划转。

    失败（含整批应付为 0）时抛 LedgerError，事务回滚，账面照旧。
    成功时只写 1 行 sealed_batches、更新 1 行 vault_state，
    写入量与批内涉及的申请笔数无关。
    """
    st = require_state(conn)
    if not isinstance(cash_cap, int) or cash_cap < 0:
        raise LedgerError("现金上限必须是非负整数（金额最小单位）。")

    # 订单行兑付后保留（供按单查询），队列末端位置取最大 end_share；
    # 队列内尚未兑付的份额 = 末端 − 当前游标。未登记份额不在队列内，不能兑付。
    queue_end_row = conn.execute(
        "SELECT COALESCE(MAX(end_share), 0) AS e FROM redemption_orders"
    ).fetchone()
    redeemable = queue_end_row["e"] - st["redeem_global"]
    if redeemable <= 0:
        raise LedgerError("队列中没有可兑付的已锁份额，封批失败，账面照旧。")
    if st["redeem_global"] + redeemable > st["init_shares"]:
        raise LedgerError("队列长度超过未兑份额，数据异常，封批失败，账面照旧。")

    price_nav, price_shares = st["nav"], st["total_shares"]
    if price_shares <= 0:
        raise LedgerError("有效份额已为零，无法锁价，封批失败，账面照旧。")

    # 现金上限约束：floor(s * nav / shares) <= cash_cap，求最大整数 s。
    # 先用 s0 = ceil(cash_cap * shares / nav) 取边界候选
    #   （ceil(a/b) = (a + b − 1) // b，全程整数代数，无浮点）；
    # floor 是阶梯函数，边界候选偶尔落在上一级台阶（实测 800003/80000、
    # 上限 350000 时 s0=35000 的应付为 350003，超限 1），故再向下回退到
    # floor 不超限为止——台阶宽度至少 1，回退至多 1 次即得最大可行份额。
    # nav = 0 时任何份额的应付都是 0，现金上限不构成约束。
    if price_nav > 0:
        s = min(redeemable,
                (cash_cap * price_shares + price_nav - 1) // price_nav)
        while s > 0 and cumulative_payable(s, price_nav, price_shares) > cash_cap:
            s -= 1
    else:
        s = redeemable
    payable = cumulative_payable(s, price_nav, price_shares)

    # 防御性校验：算超了就整体拒绝，绝不划过头寸。
    if payable > cash_cap:
        raise LedgerError("计算出的应付额超过现金上限，封批失败，账面照旧。")
    if payable <= 0:
        raise LedgerError("整批应付为零，封批失败，账面照旧。")
    if payable > st["nav"]:
        raise LedgerError("应付额超过金库净资产，封批失败，账面照旧。")

    start_global = st["redeem_global"]
    end_global = start_global + s

    # 受影响的队列订单（仅用于回显，不产生逐单账务写入）。
    # 严格按需求定义：累计应付只在“本批累计兑付份额”的全局口径上 floor；
    # 单应付 = 办理该单后的全局累计应付 − 办理前的全局累计应付。
    # 这样各单应付之和恒等于整批应付，floor 残值落在本批最后一个触达单上。
    touched = conn.execute(
        "SELECT * FROM redemption_orders WHERE start_share < ? AND end_share > ? "
        "ORDER BY start_share",
        (end_global, start_global),
    ).fetchall()
    order_results = []
    for o in touched:
        # 需求口径：累计应付只在“本批累计兑付份额”这一条全局序列上 floor 一次。
        # 单应付 = floor(办理后序列位置) − floor(办理前序列位置)，单内不二次 floor，
        # 各单应付之和恒等于整批应付，floor 残值落在本批最后一个触达单上。
        pos_before, pos_after = batch_positions(
            o["start_share"], o["end_share"], start_global, end_global)
        pay_before = cumulative_payable(pos_before, price_nav, price_shares)
        pay_after = cumulative_payable(pos_after, price_nav, price_shares)
        shares_before = max(0, min(o["end_share"], start_global) -
                            max(o["start_share"], start_global))
        shares_after = max(0, min(o["end_share"], end_global) -
                           max(o["start_share"], start_global))
        order_results.append({
            "order_no": o["order_no"],
            "shares_before": shares_before,
            "shares_redeemed": shares_after - shares_before,
            "pay_before": pay_before,
            "pay_after": pay_after,
            "payable": pay_after - pay_before,
        })

    seq = conn.execute("SELECT COALESCE(MAX(seq), 0) + 1 AS n FROM sealed_batches").fetchone()["n"]
    if not batch_no:
        batch_no = f"B{seq:04d}"
    if conn.execute("SELECT 1 FROM sealed_batches WHERE batch_no = ?", (batch_no,)).fetchone():
        raise LedgerError(f"批次号 {batch_no} 已存在，封批失败，账面照旧。")

    nav_after = st["nav"] - payable
    shares_after = st["total_shares"] - s
    if nav_after < 0 or shares_after < 0:
        raise LedgerError("划转后账面为负，封批失败，账面照旧。")

    with transaction(conn):
        conn.execute(
            "INSERT INTO sealed_batches "
            "(batch_no, seq, cash_cap, price_nav, price_shares, start_global, end_global, "
            " payable, nav_after, shares_after, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (batch_no, seq, cash_cap, price_nav, price_shares, start_global, end_global,
             payable, nav_after, shares_after, _now()),
        )
        conn.execute(
            "UPDATE vault_state SET nav = ?, total_shares = ?, redeem_global = ?, "
            "payable_balance = payable_balance + ? WHERE id = 1",
            (nav_after, shares_after, end_global, payable),
        )

    return {
        "batch_no": batch_no,
        "seq": seq,
        "shares_redeemed": s,
        "payable": payable,
        "price_nav": price_nav,
        "price_shares": price_shares,
        "start_global": start_global,
        "end_global": end_global,
        "nav_after": nav_after,
        "shares_after": shares_after,
        "orders": order_results,
    }


# ---------------------------------------------------------------------------
# 查询
# ---------------------------------------------------------------------------

def order_metrics(conn: sqlite3.Connection, order: sqlite3.Row) -> dict[str, Any]:
    """按单汇总：未兑份额、待领金额、已领金额、已兑份额与应付。"""
    st = require_state(conn)
    g = st["redeem_global"]
    redeemed_shares = max(0, min(g, order["end_share"]) - order["start_share"])
    unredeemed_shares = order["locked_shares"] - redeemed_shares

    payable_total = 0
    # 全批次扫描也无妨：不相交批次由 batch_positions 得到相同前后位置，差额为 0。
    batches = conn.execute("SELECT * FROM sealed_batches ORDER BY seq").fetchall()
    for b in batches:
        # 与封批同一口径：本批累计序列上订单边界点的 floor 之差，单内不二次 floor。
        pos_before, pos_after = batch_positions(
            order["start_share"], order["end_share"],
            b["start_global"], b["end_global"])
        pay_before = cumulative_payable(pos_before, b["price_nav"], b["price_shares"])
        pay_after = cumulative_payable(pos_after, b["price_nav"], b["price_shares"])
        payable_total += pay_after - pay_before

    claimed = conn.execute(
        "SELECT COALESCE(SUM(amount), 0) AS s FROM claims WHERE order_id = ?",
        (order["id"],),
    ).fetchone()["s"]
    pending = payable_total - claimed
    return {
        "order_no": order["order_no"],
        "locked_shares": order["locked_shares"],
        "redeemed_shares": redeemed_shares,
        "unredeemed_shares": unredeemed_shares,
        "payable_total": payable_total,
        "claimed_total": claimed,
        "pending_total": pending,
        "is_head": order["start_share"] < g < order["end_share"]
                  or (g == order["start_share"] and unredeemed_shares > 0),
    }


def get_order(conn: sqlite3.Connection, order_no: str) -> sqlite3.Row:
    row = conn.execute(
        "SELECT * FROM redemption_orders WHERE order_no = ?", (order_no,)
    ).fetchone()
    if row is None:
        raise LedgerError(f"找不到单号 {order_no}。")
    return row


def list_orders(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = conn.execute("SELECT * FROM redemption_orders ORDER BY start_share, id").fetchall()
    return [order_metrics(conn, r) for r in rows]


def list_batches(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return conn.execute("SELECT * FROM sealed_batches ORDER BY seq").fetchall()


def list_claims(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT c.*, o.order_no FROM claims c "
        "JOIN redemption_orders o ON o.id = c.order_id ORDER BY c.id"
    ).fetchall()


# ---------------------------------------------------------------------------
# 领取
# ---------------------------------------------------------------------------

def claim(conn: sqlite3.Connection, order_no: str, amount: int) -> dict[str, Any]:
    """领取：只付已划出（已封批）而尚未领取的款。"""
    if not isinstance(amount, int) or amount <= 0:
        raise LedgerError("领取金额必须是正整数（最小单位）。")
    order = get_order(conn, order_no)
    m = order_metrics(conn, order)
    if amount > m["pending_total"]:
        raise LedgerError(
            f"领取金额 {amount} 超过该单待领金额 {m['pending_total']}，拒绝领取。"
        )
    st = require_state(conn)
    if amount > st["payable_balance"]:
        raise LedgerError("金库待领款余额不足，拒绝领取。")
    with transaction(conn):
        cur = conn.execute(
            "INSERT INTO claims (order_id, amount, created_at) VALUES (?, ?, ?)",
            (order["id"], amount, _now()),
        )
        conn.execute(
            "UPDATE vault_state SET payable_balance = payable_balance - ? WHERE id = 1",
            (amount,),
        )
    return {"claim_id": cur.lastrowid, "order_no": order_no, "amount": amount,
            "pending_after": m["pending_total"] - amount}
