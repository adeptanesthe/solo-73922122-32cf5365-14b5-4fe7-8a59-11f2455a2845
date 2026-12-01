#!/usr/bin/env python3
"""Flask 路由层冒烟测试（需要安装 Flask；账务核心测试见 demo_drill.py）。

运行：PYTHONPATH=<flask 安装目录> python3 -I tests/test_web.py
"""

from __future__ import annotations

import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
# 允许通过 FLASK_PYLIBS 环境变量注入离线安装的 Flask（-I 会忽略 PYTHONPATH）
_extra = os.environ.get("FLASK_PYLIBS")
if _extra:
    sys.path.insert(0, _extra)

from app import create_app, ledger  # noqa: E402

FAILURES = []


def check(name: str, cond: bool, detail: str = "") -> None:
    print(f"  [{'PASS' if cond else 'FAIL'}] {name} {detail}")
    if not cond:
        FAILURES.append(name)


def main() -> int:
    db = os.path.join(tempfile.mkdtemp(prefix="vault-web-"), "web.db")
    app = create_app(db)
    client = app.test_client()

    print("== 未建账时展示建账表单 ==")
    r = client.get("/")
    check("首页 200", r.status_code == 200)
    check("建账表单", "期初净资产" in r.get_data(as_text=True))
    check("健康检查", client.get("/healthz").status_code == 200)

    print("== 建账校验 ==")
    r = client.post("/init", data={"init_nav": "-1", "init_shares": "10"},
                    follow_redirects=True)
    check("负净资产被拒", "非负整数" in r.get_data(as_text=True))
    r = client.post("/init", data={"init_nav": "100", "init_shares": "0"},
                    follow_redirects=True)
    check("零份额被拒", "正整数" in r.get_data(as_text=True))
    client.post("/init", data={"init_nav": "1000003", "init_shares": "100000"})

    print("== 样例与封批 ==")
    r = client.post("/sample", follow_redirects=True)
    check("载入样例", "A001" in r.get_data(as_text=True))
    r = client.post("/seal", data={"cash_cap": "12.5"}, follow_redirects=True)
    check("小数输入被拒（不 500）", r.status_code == 200 and "必须是整数" in r.get_data(as_text=True))
    r = client.post("/seal", data={"cash_cap": "200000"}, follow_redirects=True)
    body = r.get_data(as_text=True)
    check("封批1 成功", "封批 B0001 成功" in body)
    check("封批1 应付 200000", "整批应付 200000" in body)
    r = client.post("/seal", data={"cash_cap": "0"}, follow_redirects=True)
    check("零上限失败提示", "整批应付为零" in r.get_data(as_text=True))

    print("== 订单登记校验 ==")
    r = client.post("/orders", data={"order_no": "A001", "locked_shares": "1"},
                    follow_redirects=True)
    check("重复/超额单号被拒", "超过金库总份额" in r.get_data(as_text=True))
    r = client.post("/orders", data={"order_no": "", "locked_shares": "1"},
                    follow_redirects=True)
    check("空单号被拒", "单号不能为空" in r.get_data(as_text=True))

    print("== 详情页与领取 ==")
    r = client.get("/orders/A001")
    check("详情页 200", r.status_code == 200)
    check("显示未兑 10000", "未兑份额</dt><dd>10000" in r.get_data(as_text=True))
    check("默认先显示余额（待领金额）", "待领金额</dt>" in r.get_data(as_text=True))
    check("默认不展开逐批明细", "打开分批明细" in r.get_data(as_text=True)
          and "本批兑付份额" not in r.get_data(as_text=True))
    r = client.get("/orders/A001?detail=1")
    body = r.get_data(as_text=True)
    check("带 detail=1 展开逐批明细", "本批兑付份额" in body and "B0001" in body)
    check("明细页可收起", "收起明细" in body)
    r = client.get("/orders/NOPE", follow_redirects=True)
    check("未知单号跳转提示", "找不到单号" in r.get_data(as_text=True))
    r = client.post("/claim", data={"order_no": "A001", "amount": "50000"},
                    follow_redirects=True)
    check("领取成功", "领取成功" in r.get_data(as_text=True))
    r = client.post("/claim", data={"order_no": "A001", "amount": "99999999"},
                    follow_redirects=True)
    check("超额领取被拒", "超过该单待领金额" in r.get_data(as_text=True))
    r = client.post("/claim", data={"order_no": "A003", "amount": "1"},
                    follow_redirects=True)
    check("无款可领被拒", "待领金额 0" in r.get_data(as_text=True))

    print("== 重置 ==")
    r = client.post("/init", data={"init_nav": "10", "init_shares": "5"},
                    follow_redirects=True)
    with app.app_context():
        st = ledger.require_state(ledger.connect(db))
        check("重置后账面刷新", st["init_nav"] == 10 and st["init_shares"] == 5)
        check("重置后批次清空",
              ledger.connect(db).execute("SELECT COUNT(*) FROM sealed_batches").fetchone()[0] == 0)

    print(f"\n网页冒烟测试：{len(FAILURES)} 个失败")
    return 1 if FAILURES else 0


if __name__ == "__main__":
    sys.exit(main())
