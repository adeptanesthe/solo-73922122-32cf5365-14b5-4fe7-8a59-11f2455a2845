"""代币金库离线演练 —— Flask 路由层（服务端渲染，无外部网络依赖）。"""

from __future__ import annotations

import os
import sqlite3
from typing import Any

from flask import (Flask, flash, g, redirect, render_template, request, url_for)

from . import ledger
from .ledger import LedgerError, cumulative_payable

DB_PATH = os.environ.get("VAULT_DB_PATH", "/data/vault.db")


def create_app(db_path: str | None = None) -> Flask:
    app = Flask(__name__)
    app.config["SECRET_KEY"] = os.environ.get("VAULT_SECRET_KEY", "offline-drill-secret")
    app.config["DB_PATH"] = db_path or DB_PATH
    os.makedirs(os.path.dirname(app.config["DB_PATH"]), exist_ok=True)

    def get_db() -> sqlite3.Connection:
        if "db" not in g:
            g.db = ledger.connect(app.config["DB_PATH"])
        return g.db

    @app.teardown_appcontext
    def close_db(_exc: BaseException | None) -> None:
        db = g.pop("db", None)
        if db is not None:
            db.close()

    def parse_int(field: str, label: str) -> int:
        raw = request.form.get(field, "").strip()
        if raw == "":
            raise LedgerError(f"{label}不能为空。")
        try:
            # int() 拒绝小数点、科学计数法等非整数字面量
            return int(raw, 10)
        except ValueError:
            raise LedgerError(f"{label}必须是整数（最小单位），收到：{raw}")

    def state_or_none() -> sqlite3.Row | None:
        return get_db().execute("SELECT * FROM vault_state WHERE id = 1").fetchone()

    # ---------------- 首页总览 ----------------
    @app.route("/")
    def index() -> str:
        db = get_db()
        st = state_or_none()
        ctx: dict[str, Any] = {"st": st}
        if st is not None:
            ctx.update({
                "orders": ledger.list_orders(db),
                "batches": ledger.list_batches(db)[-10:][::-1],
                "claims": ledger.list_claims(db)[-10:][::-1],
            })
        return render_template("index.html", **ctx)

    # ---------------- 初始化 / 重置 ----------------
    @app.route("/init", methods=["POST"])
    def init_vault():
        init_nav = parse_int("init_nav", "期初净资产")
        init_shares = parse_int("init_shares", "总份额")
        try:
            ledger.reset(get_db(), init_nav, init_shares)
            flash(f"建账成功：净资产 {init_nav}，总份额 {init_shares}（均为最小单位整数）。", "ok")
        except LedgerError as e:
            flash(str(e), "err")
        return redirect(url_for("index"))

    @app.route("/sample", methods=["POST"])
    def load_sample():
        ledger.seed_sample(get_db())
        flash("已载入演练样例：净资产 1,000,003 / 份额 100,000，排队订单 A001(30000)、A002(50000)、A003(20000)。", "ok")
        return redirect(url_for("index"))

    # ---------------- 订单登记 ----------------
    @app.route("/orders", methods=["POST"])
    def create_order():
        order_no = request.form.get("order_no", "").strip()
        locked = parse_int("locked_shares", "已锁份额")
        try:
            ledger.register_order(get_db(), order_no, locked)
            flash(f"订单 {order_no} 已入队，锁定份额 {locked}。", "ok")
        except LedgerError as e:
            flash(str(e), "err")
        return redirect(url_for("index"))

    # ---------------- 封批 ----------------
    @app.route("/seal", methods=["POST"])
    def seal():
        cash_cap = parse_int("cash_cap", "现金上限")
        try:
            r = ledger.seal_batch(get_db(), cash_cap)
            lines = [
                f"封批 {r['batch_no']} 成功：兑付份额 {r['shares_redeemed']}，"
                f"整批应付 {r['payable']}（现金上限 {cash_cap}）。",
                f"锁价 = {r['price_nav']} / {r['price_shares']}"
                f"（约 {r['price_nav'] / r['price_shares']:.6f}，账内按分数精确计算）。",
            ]
            for o in r["orders"]:
                lines.append(
                    f"  · {o['order_no']}：本批兑 {o['shares_redeemed']} 份，"
                    f"应付 {o['payable']}（累计应付 {o['pay_before']} → {o['pay_after']}）"
                )
            if not r["orders"]:
                lines.append("  · 本批未触达任何队列订单。")
            lines.append(f"封批后净资产 {r['nav_after']}，有效份额 {r['shares_after']}。")
            flash("\n".join(lines), "ok")
        except LedgerError as e:
            flash(str(e), "err")
        return redirect(url_for("index"))

    # ---------------- 按单查询 ----------------
    @app.route("/orders/<order_no>")
    def order_detail(order_no: str) -> str:
        db = get_db()
        try:
            order = ledger.get_order(db, order_no)
        except LedgerError as e:
            flash(str(e), "err")
            return redirect(url_for("index"))
        m = ledger.order_metrics(db, order)
        st = state_or_none()
        batches = db.execute(
            "SELECT * FROM sealed_batches WHERE end_global > ? AND start_global < ? ORDER BY seq",
            (order["start_share"], order["end_share"]),
        ).fetchall()
        per_batch = []
        for b in batches:
            # 与封批同口径：本批累计序列上订单边界点的 floor 之差
            pos_before, pos_after = ledger.batch_positions(
                order["start_share"], order["end_share"],
                b["start_global"], b["end_global"])
            shares = max(0, min(order["end_share"], b["end_global"]) -
                         max(order["start_share"], b["start_global"]))
            per_batch.append({
                "batch_no": b["batch_no"],
                "shares": shares,
                "payable": cumulative_payable(pos_after, b["price_nav"], b["price_shares"])
                           - cumulative_payable(pos_before, b["price_nav"], b["price_shares"]),
            })
        claims = db.execute(
            "SELECT * FROM claims WHERE order_id = ? ORDER BY id", (order["id"],)
        ).fetchall()
        return render_template("order.html", m=m, st=st,
                               per_batch=per_batch, claims=claims)

    # ---------------- 领取 ----------------
    @app.route("/claim", methods=["POST"])
    def make_claim():
        order_no = request.form.get("order_no", "").strip()
        amount = parse_int("amount", "领取金额")
        try:
            r = ledger.claim(get_db(), order_no, amount)
            flash(f"领取成功：订单 {r['order_no']} 领取 {r['amount']}，"
                  f"该单剩余待领 {r['pending_after']}。", "ok")
        except LedgerError as e:
            flash(str(e), "err")
        return redirect(url_for("index"))

    # ---------------- 健康检查 ----------------
    @app.route("/healthz")
    def healthz() -> tuple[str, int]:
        state_or_none()
        return "ok", 200

    @app.errorhandler(LedgerError)
    def handle_ledger_error(e: LedgerError):
        # 业务校验失败：原样提示，账务层已回滚，账面不变
        flash(str(e), "err")
        return redirect(url_for("index"))

    @app.errorhandler(sqlite3.Error)
    def handle_db_error(e: sqlite3.Error):
        flash(f"数据库错误，操作未生效：{e}", "err")
        return redirect(url_for("index"))

    @app.errorhandler(500)
    def handle_server_error(e):
        flash("服务器内部错误，操作未生效，请检查输入后重试。", "err")
        return redirect(url_for("index"))

    return app
