"""按采样区间核定异常的契约与业务流程测试。

覆盖任务场景：
- 前段 200 次/2 故障保留；本段随后 100 次/1 故障（1% > 0.5%）核定合格，
  生成异常核定单原号、抽检依据与受理号并关联监察单；
- 同一时段更正为 100 次/0 故障：原报与更正只算一份，重送更正幂等不重复计数，
  不能再按 1% 发起新抽检，也不产生第二张现场单；
- 班组凭核定单原号领取：可领到有待核原报的现场工作，或收到转资料岗的结果；
- 现场工单禁止填报“已查证故障”；转资料核验后旧领取令牌不能再出队；
- 监察员凭原回执领取/交回核对材料，案件视图展示继续办理人、原抽检依据与更正结论；
- 未核定/运行次数无效逐项说明缺项，不算正常；阈值严格超过 0.5%。
"""
from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path

# 每个测试进程使用独立的工作台账库；采样库在每个用例 setUp 中再按方法隔离。
_ROOT_TMP = tempfile.mkdtemp(prefix="test-sampling-root-")
os.environ.setdefault("WORKBENCH_DB", str(Path(_ROOT_TMP) / "workbench.sqlite3"))
os.environ.setdefault("DISPATCH_DB", str(Path(_ROOT_TMP) / "dispatch.sqlite3"))

from fastapi.testclient import TestClient  # noqa: E402

from app.main import app  # noqa: E402


class SamplingWorkflowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.client = TestClient(app)
        cls.root = Path(tempfile.mkdtemp(prefix="test-sampling-"))

    def setUp(self):
        self.sampling_db = self.root / f"sampling-{self._testMethodName}.sqlite3"
        os.environ["SAMPLING_DB"] = str(self.sampling_db)
        # 确保上一用例的连接不会复用（每次请求都新开连接，这里仅清理残留文件）。
        for suffix in ("", "-wal", "-shm"):
            p = Path(str(self.sampling_db) + suffix)
            if p.exists():
                p.unlink()

    # -- 便捷封装 ---------------------------------------------------------

    def post(self, path, body):
        resp = self.client.post(path, json=body)
        self.assertLess(
            resp.status_code, 500,
            f"POST {path} raised server error: {resp.status_code} {resp.text[:1200]}",
        )
        return resp

    def get(self, path, params=None):
        resp = self.client.get(path, params=params)
        self.assertLess(
            resp.status_code, 500,
            f"GET {path} raised server error: {resp.status_code} {resp.text[:1200]}",
        )
        return resp

    def submit_segment(self, elevator, segment, runs, faults, **extra):
        body = {
            "电梯编号": elevator,
            "区间编号": segment,
            "运行次数": runs,
            "故障次数": faults,
            "数据来源": "物联网监测端",
        }
        body.update(extra)
        return self.post("/api/sampling/intervals", body).json()["report"]

    def adjudicate(self, elevator, segment, **extra):
        body = {"电梯编号": elevator, "区间编号": segment, "监察员": "监察员陈刚"}
        body.update(extra)
        resp = self.post("/api/sampling/adjudicate", body)
        self.assertEqual(resp.status_code, 200, resp.text)
        return resp.json()

    def scenario_qualified_case(self, elevator="TJ-TEST-SCENE-01", segment="SEG-CUR"):
        """构造任务叙述中的合格原案：100 次/1 故障，返回关键编号。"""
        self.submit_segment(
            elevator, "SEG-PREV", 200, 2,
            起始运行序号=1, 结束运行序号=200, 现场线索="前段两次故障（历史时段）",
        )
        self.submit_segment(
            elevator, segment, 100, 1,
            起始运行序号=201, 结束运行序号=300,
            现场线索="原报现场线索：运行中门机异响并发生一次故障停梯，待现场核查",
            签出人="监测端小周",
        )
        adj = self.adjudicate(elevator, segment)
        self.assertTrue(adj["eligible"], adj)
        self.assertEqual(adj["verdict"], "具备送检资格")
        self.assertEqual(adj["rate_percent"], 1.0)
        return adj

    # -- 测试用例 ---------------------------------------------------------

    def test_01_field_branch_full_narrative(self):
        elevator = "TJ-TEST-FIELD-01"
        adj = self.scenario_qualified_case(elevator)
        case_no = adj["case_no"]
        self.assertEqual(adj["核定单号"], case_no)
        self.assertEqual(adj["异常核定单号"], case_no)
        accept_no = adj["spot_check"]["受理号"]
        basis_no = adj["spot_check"]["抽检依据编号"]
        sup_id = adj["supervision_order"]["id"]
        order_no = adj["field_order"]["order_no"]
        self.assertTrue(accept_no.startswith("SL-"))
        self.assertTrue(basis_no.startswith("YJ-"))
        self.assertTrue(case_no.startswith("HD-"))
        self.assertTrue(order_no.startswith("XC-"))
        # 受理后、班组领取前，现场工单处于待领取。
        self.assertEqual(adj["field_order"]["status"], "待领取")

        # 监察员重新打开监察单：能看到提交抽检时的原数据与已签发依据。
        sup_resp = self.get(f"/api/supervise/{sup_id}")
        self.assertEqual(sup_resp.status_code, 200, sup_resp.text)
        sup = sup_resp.json()
        self.assertEqual(sup["关联核定单号"], case_no)
        self.assertEqual(sup["关联受理号"], accept_no)
        self.assertEqual(sup["抽检依据编号"], basis_no)
        self.assertEqual(sup["提交抽检时原数据"]["运行次数"], 100)
        self.assertEqual(sup["提交抽检时原数据"]["故障次数"], 1)
        self.assertEqual(sup["原数据快照"]["故障次数"], 1)
        self.assertEqual(sup["抽检依据"]["受理号"], accept_no)

        # 案件详情：更正前只有原报，原数据冻结为 100/1。
        detail = self.get(f"/api/sampling/cases/{case_no}").json()
        self.assertEqual(detail["提交抽检时原数据"]["故障次数"], 1)
        self.assertIsNone(detail["更正后的区间结论"])

        # 监测端签出同一时段更正：100 次、0 故障。
        corr_resp = self.post("/api/sampling/corrections", {
            "电梯编号": elevator, "区间编号": "SEG-CUR",
            "运行次数": 100, "故障次数": 0,
            "更正编号": "GZ-FIELD-0001",
            "更正原因": "监测端复核该次为误报，本段实际 0 故障",
            "签出人": "监测端老吴",
        })
        self.assertEqual(corr_resp.status_code, 200, corr_resp.text)
        corr = corr_resp.json()
        self.assertFalse(corr["replayed"])
        self.assertEqual(corr["corrected_conclusion"]["故障率百分比"], 0.0)
        self.assertFalse(corr["adjudication"]["eligible"])
        self.assertEqual(corr["adjudication"]["verdict"], "不具备送检资格")

        # 重送同一次更正（同更正编号）只返回原版本。
        replay1 = self.post("/api/sampling/corrections", {
            "电梯编号": elevator, "区间编号": "SEG-CUR",
            "运行次数": 100, "故障次数": 0,
            "更正编号": "GZ-FIELD-0001",
            "更正原因": "监测端复核该次为误报，本段实际 0 故障",
            "签出人": "监测端老吴",
        }).json()
        self.assertTrue(replay1["replayed"])
        self.assertEqual(replay1["correction"]["报告编号"], corr["correction"]["报告编号"])

        # 不带更正编号、内容完全相同的重送同样幂等。
        replay2 = self.post("/api/sampling/corrections", {
            "电梯编号": elevator, "区间编号": "SEG-CUR",
            "运行次数": 100, "故障次数": 0,
            "更正原因": "监测端复核该次为误报，本段实际 0 故障",
            "签出人": "监测端老吴",
        }).json()
        self.assertTrue(replay2["replayed"])

        # 区间归并：原报+更正只算一个区间、两个版本。
        groups = self.get("/api/sampling/intervals", params={"电梯编号": elevator}).json()["items"]
        cur = next(g for g in groups if g["interval_key"].endswith("::SEG-CUR"))
        self.assertEqual(cur["revision_count"], 2)
        self.assertEqual(cur["effective"]["故障次数"], 0)
        self.assertEqual(cur["原报"]["故障次数"], 1)
        self.assertEqual(len(cur["更正记录"]), 1)

        # 再核定最新版本：不合格，但仍是同一核定单、同一张现场单。
        adj2 = self.adjudicate(elevator, "SEG-CUR")
        self.assertFalse(adj2["eligible"])
        self.assertEqual(adj2["case_no"], case_no)
        self.assertEqual(adj2["field_order"]["order_no"], order_no)

        # 本段不能再以 1% 发起新抽检：新签发请求被拒，已签发依据仍在。
        blocked = self.post("/api/sampling/spot-checks", {
            "电梯编号": elevator, "区间编号": "SEG-CUR",
        })
        self.assertEqual(blocked.status_code, 409)
        again = self.post("/api/sampling/spot-checks", {"核定单号": case_no}).json()
        self.assertTrue(again["replayed"])
        self.assertEqual(again["spot_check"]["受理号"], accept_no)

        # 案件视图同时保留原抽检依据与更正后结论。
        detail = self.get(f"/api/sampling/cases/{case_no}").json()
        self.assertEqual(len(detail["revisions"]), 2)
        self.assertEqual(detail["提交抽检时原数据"]["故障次数"], 1)
        self.assertEqual(detail["原抽检依据"]["受理号"], accept_no)
        corrected = detail["更正后的区间结论"]
        self.assertEqual(corrected["运行次数"], 100)
        self.assertEqual(corrected["故障次数"], 0)
        self.assertEqual(corrected["核定结论"], "不具备送检资格")

        # 更正之后重开原监察单：曾采用的运行数据与已签发抽检依据仍原样可查。
        sup_after = self.get(f"/api/supervise/{sup_id}").json()
        self.assertEqual(sup_after["提交抽检时原数据"]["运行次数"], 100)
        self.assertEqual(sup_after["提交抽检时原数据"]["故障次数"], 1)
        self.assertEqual(sup_after["采用运行数据"]["故障次数"], 1)
        self.assertEqual(sup_after["抽检依据"]["受理号"], accept_no)
        self.assertEqual(sup_after["抽检依据"]["抽检依据编号"], basis_no)
        # 监察单上同时能看到更正后的结论。
        self.assertEqual(sup_after["更正后区间结论"]["fault_rate_percent"], 0.0)

        # 前段 200/2 的故障不被本段改报抹掉；按最新有效版本合计 300/2。
        summary = self.get(f"/api/sampling/elevators/{elevator}/summary").json()
        self.assertEqual(summary["effective_totals"]["runs"], 300)
        self.assertEqual(summary["effective_totals"]["faults"], 2)
        prev = next(i for i in summary["intervals"] if i["interval_key"].endswith("::SEG-PREV"))
        self.assertEqual(prev["effective"]["故障次数"], 2)

        # 班组凭异常核定单原号领取，收到有待核原报的现场工作。
        claim = self.post("/api/sampling/field-orders/claim", {
            "核定单号": case_no, "班组": "河东现场班组A", "领取人": "小赵",
        }).json()
        self.assertEqual(claim["claim_outcome"], "field_work")
        token = claim["token"]
        self.assertEqual(claim["order_no"], order_no)
        original_work = claim["work"]["original_report"]
        self.assertEqual(original_work["故障次数"], 1)
        self.assertTrue(original_work["待核"])
        self.assertIn("门机", original_work["现场线索"])
        self.assertEqual(claim["work"]["更正后的区间结论"]["故障次数"], 0)

        # 留在现场核对的工单不能填成“已查证故障”。
        bad = self.post(f"/api/sampling/field-orders/{order_no}/complete", {
            "token": token, "result": "已查证故障", "summary": "班组直接认定故障",
        })
        self.assertEqual(bad.status_code, 409)
        self.assertIn("已查证故障", bad.json()["detail"])
        field_items = self.get("/api/sampling/field-orders").json()["items"]
        order = next(o for o in field_items if o["order_no"] == order_no)
        self.assertEqual(order["status"], "现场核对中")

        # 监察员用原回执实际领取核对材料。
        recv = self.post(f"/api/sampling/cases/{case_no}/materials/receive", {
            "回执号": accept_no, "监察员": "监察员陈刚", "备注": "领取原报线索材料",
        })
        self.assertEqual(recv.status_code, 200, recv.text)
        self.assertEqual(recv.json()["holder"], "监察员陈刚")

        # 登记材料并凭原回执交回。
        added = self.post(f"/api/sampling/cases/{case_no}/materials", {
            "回执号": accept_no,
            "材料清单": [{"材料名称": "原报故障照片", "页数": 3}],
            "提交人": "小赵",
        })
        self.assertEqual(added.status_code, 200, added.text)
        ret = self.post(f"/api/sampling/cases/{case_no}/materials/return", {
            "回执号": accept_no, "监察员": "监察员陈刚", "备注": "核对完毕交回",
        })
        self.assertEqual(ret.status_code, 200, ret.text)

        # 现场以允许的结果完成回执。
        done = self.post(f"/api/sampling/field-orders/{order_no}/complete", {
            "token": token,
            "result": "现场核对完成",
            "summary": "现场核对门机线索未复现，记录在案",
            "materials": [{"材料名称": "现场核对记录单"}],
        })
        self.assertEqual(done.status_code, 200, done.text)
        self.assertEqual(done.json()["status"], "现场核对完成")

        final_view = self.get(f"/api/sampling/cases/{case_no}").json()
        self.assertIn("河东现场班组A", final_view["current_owner"])
        self.assertEqual(final_view["field_order"]["status"], "现场核对完成")
        actions = [r["动作"] for r in final_view["核对材料"]["回执记录"]]
        self.assertEqual(actions, ["领取", "交回"])

        # 口径计数：两个区间、一份案件/依据/现场单、一次更正版本、两次重送事件。
        ov = self.get("/api/sampling/overview").json()
        self.assertEqual(ov["interval_count"], 2)
        self.assertEqual(ov["correction_version_count"], 1)
        self.assertEqual(ov["correction_replay_count"], 2)
        self.assertEqual(ov["case_count"], 1)
        self.assertEqual(ov["spot_check_count"], 1)
        self.assertEqual(ov["field_order_status"].get("现场核对完成"), 1)

    def test_02_transfer_to_records_branch_and_stale_claim(self):
        elevator = "TJ-TEST-TRANSFER-02"
        adj = self.scenario_qualified_case(elevator, "SEG-CUR")
        case_no = adj["case_no"]
        accept_no = adj["spot_check"]["受理号"]
        order_no = adj["field_order"]["order_no"]

        # 监测端签出更正：本段改为 100 次、0 故障（原报线索仍待核）。
        corr = self.post("/api/sampling/corrections", {
            "电梯编号": elevator, "区间编号": "SEG-CUR",
            "运行次数": 100, "故障次数": 0,
            "更正编号": "GZ-TRANSFER-0001",
            "更正原因": "监测端复核为误报，本段实际 0 故障",
            "签出人": "监测端老吴",
        }).json()
        self.assertEqual(corr["corrected_conclusion"]["故障次数"], 0)
        self.assertEqual(corr["case"]["case_no"], case_no)

        # 班组先领取（旧领取）。
        claim = self.post("/api/sampling/field-orders/claim", {
            "核定单号": case_no, "班组": "现场班组B", "领取人": "小钱",
        }).json()
        self.assertEqual(claim["claim_outcome"], "field_work")
        old_token = claim["token"]
        self.assertEqual(claim["work"]["更正后的区间结论"]["故障次数"], 0)

        # 监察员撤回现场资格，交资料岗继续核验。
        tr = self.post(f"/api/sampling/cases/{case_no}/transfer-to-records", {
            "监察员": "监察员陈刚", "原因": "更正后本段 0 故障，撤回现场抽检资格",
        })
        self.assertEqual(tr.status_code, 200, tr.text)
        tr_json = tr.json()
        self.assertFalse(tr_json["replayed"])
        self.assertEqual(tr_json["field_order"]["status"], "已转资料核验")
        self.assertEqual(tr_json["field_order"]["field_qualification"], "已撤回")
        task_no = tr_json["records_task"]["task_no"]
        self.assertTrue(task_no.startswith("ZL-"))
        self.assertEqual(tr_json["records_task"]["status"], "待领取")

        # 旧领取令牌不能再出队。
        stale = self.post(f"/api/sampling/field-orders/{order_no}/complete", {
            "token": old_token, "result": "现场核对完成",
        })
        self.assertEqual(stale.status_code, 409)
        self.assertIn("转资料核验", stale.json()["detail"])

        # 旧令牌进入退役列表，且当前活动令牌已清空。
        orders = self.get("/api/sampling/field-orders").json()["items"]
        order = next(o for o in orders if o["order_no"] == order_no)
        self.assertIn(old_token, order["retired_tokens"])
        self.assertIsNone(order.get("claim_token"))

        # 班组凭核定单原号再次领取，收到的是转资料核验的结果而非现场令牌。
        reclaimed = self.post("/api/sampling/field-orders/claim", {
            "核定单号": case_no, "班组": "现场班组B",
        }).json()
        self.assertEqual(reclaimed["claim_outcome"], "records_verification")
        self.assertNotIn("token", reclaimed)
        self.assertEqual(reclaimed["records_task"]["task_no"], task_no)

        # 重复转岗幂等，不产生第二张资料任务/现场单。
        tr2 = self.post(f"/api/sampling/cases/{case_no}/transfer-to-records", {"监察员": "陈刚"})
        self.assertEqual(tr2.status_code, 200)
        self.assertTrue(tr2.json()["replayed"])

        # 资料岗领取并完成核验。
        rc = self.post("/api/sampling/records/claim", {
            "核定单号": case_no, "资料岗人员": "资料岗孙姐",
        })
        self.assertEqual(rc.status_code, 200, rc.text)
        rc_json = rc.json()
        rtoken = rc_json["token"]
        self.assertEqual(rc_json["task_no"], task_no)
        done = self.post(f"/api/sampling/records-tasks/{task_no}/complete", {
            "token": rtoken,
            "核验结论": "资料核验完成：原报线索与监测原始记录一致，更正是误报复核",
            "summary": "资料岗继续核验并留档",
        })
        self.assertEqual(done.status_code, 200, done.text)
        self.assertEqual(done.json()["status"], "核验完成")

        # 监察员凭原回执领取/交回材料。
        self.post(f"/api/sampling/cases/{case_no}/materials/receive",
                  {"回执号": accept_no, "监察员": "监察员陈刚"})
        ret = self.post(f"/api/sampling/cases/{case_no}/materials/return",
                        {"回执号": accept_no, "监察员": "监察员陈刚"})
        self.assertEqual(ret.status_code, 200, ret.text)

        # 错误回执号被拒。
        bad_receipt = self.post(f"/api/sampling/cases/{case_no}/materials/receive",
                                {"回执号": "SL-NOT-REAL", "监察员": "x"})
        self.assertEqual(bad_receipt.status_code, 409)

        view = self.get(f"/api/sampling/cases/{case_no}").json()
        self.assertIn("资料岗孙姐", view["current_owner"])
        self.assertEqual(view["field_order"]["status"], "已转资料核验")
        self.assertEqual(view["records_task"]["status"], "核验完成")
        self.assertEqual(view["原抽检依据"]["受理号"], accept_no)
        self.assertEqual(view["更正后的区间结论"]["故障次数"], 0)

        field_count = len([o for o in self.get("/api/sampling/field-orders").json()["items"]
                           if o["case_no"] == case_no])
        records_count = len([t for t in self.get("/api/sampling/records-tasks").json()["items"]
                             if t["case_no"] == case_no])
        self.assertEqual(field_count, 1)
        self.assertEqual(records_count, 1)
        ov = self.get("/api/sampling/overview").json()
        self.assertEqual(ov["case_count"], 1)
        self.assertEqual(ov["spot_check_count"], 1)

    def test_03_invalid_or_unresolved_records_explain_missing_item(self):
        cases = [
            ({"电梯编号": "TJ-BAD-0", "区间编号": "S1", "运行次数": 0, "故障次数": 0},
             "运行次数", "无效"),
            ({"电梯编号": "TJ-BAD-1", "区间编号": "S1", "运行次数": "abc", "故障次数": 0},
             "运行次数", "无效"),
            ({"电梯编号": "TJ-BAD-2", "区间编号": "S1", "运行次数": 100},
             "故障次数", "缺失"),
            ({"电梯编号": "TJ-BAD-3", "区间编号": "S1", "运行次数": 100, "故障次数": 150},
             "故障次数", "无效"),
            ({"电梯编号": "TJ-BAD-4", "区间编号": "S1", "故障次数": 1},
             "运行次数", "缺失"),
            ({"电梯编号": "TJ-BAD-5", "区间编号": "S1", "运行次数": -3, "故障次数": 0},
             "运行次数", "无效"),
        ]
        for payload, field_name, state in cases:
            with self.subTest(payload=payload):
                resp = self.post("/api/sampling/adjudicate", payload)
                self.assertEqual(resp.status_code, 200, resp.text)
                j = resp.json()
                self.assertEqual(j["verdict"], "未核定")
                self.assertFalse(j["eligible"])
                self.assertIsNone(j["case_no"])
                problem_fields = [i["字段"] for i in j["问题项"]]
                self.assertIn(field_name, problem_fields)
                self.assertTrue(any(i["字段"] == field_name and i["状态"] == state
                                    for i in j["问题项"]), j["问题项"])
                self.assertNotIn("正常", j["verdict"])

        # 先登记一条运行次数为空白的记录，再按区间核定：同样明确缺项。
        self.post("/api/sampling/intervals", {
            "电梯编号": "TJ-BAD-6", "区间编号": "S1",
            "运行次数": "   ", "故障次数": "1",
        })
        j = self.adjudicate("TJ-BAD-6", "S1")
        self.assertEqual(j["verdict"], "未核定")
        self.assertIn("运行次数", j["缺失项"])

        # 有效但故障率为 0：是“不具备送检资格”，而不是“未核定/正常”。
        j = self.post("/api/sampling/adjudicate", {
            "电梯编号": "TJ-OK-ZERO", "区间编号": "S1", "运行次数": 100, "故障次数": 0,
        }).json()
        self.assertEqual(j["verdict"], "不具备送检资格")
        self.assertFalse(j["eligible"])

        ov = self.get("/api/sampling/overview").json()
        self.assertEqual(ov["case_count"], 0)
        self.assertEqual(ov["spot_check_count"], 0)
        self.assertGreaterEqual(ov["unresolved_count"], len(cases) + 1)

    def test_04_threshold_is_strict_and_english_aliases_work(self):
        # 恰好 0.5% 不属于“超过 0.5%”。
        j = self.post("/api/sampling/adjudicate", {
            "电梯编号": "TJ-EDGE-EQ", "区间编号": "S1", "运行次数": 200, "故障次数": 1,
        }).json()
        self.assertEqual(j["rate_percent"], 0.5)
        self.assertEqual(j["verdict"], "不具备送检资格")
        self.assertFalse(j["eligible"])

        # 1/199 ≈ 0.5025% > 0.5%，合格；英文键与兼容别名路径同样可用。
        resp = self.post("/api/sample/adjudicate", {
            "elevator_code": "TJ-EDGE-EN", "interval_no": "EN-SEG",
            "runs": 199, "faults": 1, "inspector": "Inspector Wang",
        })
        self.assertEqual(resp.status_code, 200, resp.text)
        j = resp.json()
        self.assertTrue(j["eligible"], j)
        case_no = j["case_no"]

        # 兼容领取路径与英文请求键。
        claim = self.post("/api/sampling/field-claim", {
            "case_no": case_no, "crew": "English Crew", "claimer": "Wang Li",
        })
        self.assertEqual(claim.status_code, 200, claim.text)
        self.assertEqual(claim.json()["claim_outcome"], "field_work")

        # 另一个兼容核定路径 /api/sampling/verify。
        resp = self.post("/api/sampling/verify", {
            "电梯编号": "TJ-EDGE-V", "区间编号": "V1", "运行次数": 50, "故障次数": 1,
        })
        self.assertEqual(resp.status_code, 200, resp.text)
        self.assertTrue(resp.json()["eligible"])

    def test_05_original_report_number_is_idempotent_and_conflicts_are_409(self):
        body = {
            "电梯编号": "TJ-IDEM-1", "区间编号": "S1", "运行次数": 100, "故障次数": 1,
            "报告编号": "YB-IDEM-0001",
        }
        first = self.post("/api/sampling/intervals", body).json()
        second = self.post("/api/sampling/intervals", body).json()
        self.assertFalse(first["replayed"])
        self.assertTrue(second["replayed"])
        self.assertEqual(first["report"]["id"], second["report"]["id"])

        conflict = self.post("/api/sampling/intervals", {
            **body, "运行次数": 100, "故障次数": 2,
        })
        self.assertEqual(conflict.status_code, 409)

        groups = self.get("/api/sampling/intervals",
                         params={"电梯编号": "TJ-IDEM-1"}).json()["items"]
        self.assertEqual(len(groups), 1)
        self.assertEqual(groups[0]["revision_count"], 1)

    def test_06_openapi_exposes_core_contract(self):
        schema = self.client.get("/openapi.json").json()
        for path in (
            "/api/sampling/adjudicate",
            "/api/sampling/corrections",
            "/api/sampling/cases/{case_no}",
            "/api/sampling/field-orders/claim",
            "/api/sampling/field-orders/{order_no}/complete",
            "/api/sampling/cases/{case_no}/transfer-to-records",
            "/api/sampling/records/claim",
            "/api/sampling/cases/{case_no}/materials/receive",
        ):
            self.assertIn(path, schema["paths"], path)

    def test_07_health_and_legacy_contracts_still_work(self):
        self.assertEqual(self.get("/api/health").json()["ok"], True)
        resp = self.get("/api/analysis/dashboard")
        self.assertEqual(resp.status_code, 200)
        self.assertIn("safety_metrics", resp.json())

    def test_08_two_step_submission_and_list_views(self):
        elevator = "TJ-TEST-TWOSTEP-08"
        self.submit_segment(elevator, "SEG-A", 100, 1)
        # 先核定但不立即签发抽检。
        adj = self.post("/api/sampling/adjudicate", {
            "电梯编号": elevator, "区间编号": "SEG-A",
            "监察员": "监察员陈刚", "提交抽检": False,
        }).json()
        self.assertTrue(adj["eligible"])
        case_no = adj["case_no"]
        self.assertIsNone(adj["spot_check"])
        self.assertIsNone(adj["field_order"])

        cases = self.get("/api/sampling/cases", params={"elevator": elevator}).json()["items"]
        self.assertEqual(len(cases), 1)
        self.assertEqual(cases[0]["status"], "已核定")

        # 再凭核定单号提交抽检，签发依据/受理号/现场单/监察单。
        issued = self.post("/api/sampling/spot-checks", {"核定单号": case_no, "监察员": "陈刚"})
        self.assertEqual(issued.status_code, 200, issued.text)
        body = issued.json()
        self.assertFalse(body["replayed"])
        self.assertTrue(body["spot_check"]["受理号"].startswith("SL-"))
        self.assertTrue(body["field_order"]["order_no"].startswith("XC-"))
        self.assertTrue(body["supervision_order"]["id"] > 0)

        # 重复提交同一核定单幂等。
        again = self.post("/api/sampling/spot-checks", {"核定单号": case_no}).json()
        self.assertTrue(again["replayed"])
        self.assertEqual(again["spot_check"]["受理号"], body["spot_check"]["受理号"])

        materials = self.get("/api/sampling/materials").json()
        self.assertTrue(any(p["case_no"] == case_no for p in materials["items"]))
        adj_list = self.get("/api/sampling/adjudications", params={"case_no": case_no}).json()
        self.assertEqual(len(adj_list["items"]), 1)

        # 兼容别名前缀也能取到案件。
        alias_case = self.get(f"/api/inspection/cases/{case_no}")
        self.assertEqual(alias_case.status_code, 200)
        self.assertEqual(alias_case.json()["case_no"], case_no)


if __name__ == "__main__":
    unittest.main()
