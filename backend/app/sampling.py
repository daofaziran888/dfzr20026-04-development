"""按指定采样区间核定异常：送检资格判定、监察单关联、更正去重与现场/资料核验流转。

业务规则（与监察业务口径一致）：

1. 采样区间以 ``(电梯编号, 区间编号)`` 标识同一时段；原报与同一时段的更正属于
   同一个区间，计数只算一份。更正保留为新版本，重送同一更正（更正编号或相同内容）
   幂等返回，不新增版本、不重复计数。
2. 核定先校验“有效运行次数/故障次数”。缺失、非整数、非正数等问题逐项说明，
   核定结论为“未核定”，绝不计为正常。
3. 故障率 = 故障次数 / 运行次数 × 100，严格超过阈值（默认 0.5%）才具备送检资格。
4. 合格核定生成“异常核定单（原号）”、抽检依据编号与受理号，并创建/关联监察单，
   冻结提交抽检时采用的原数据快照与抽检依据；监察员重开监察单即可回看。
5. 同一区间的更正产生“更正后的区间结论”，但不改写已签发依据与原监察单，
   也不产生第二张有效现场单；其他时段（如前段 200 次/2 故障）不受本段改报影响。
6. 现场核对工单不得填报“已查证故障”；撤回现场资格转资料岗后，旧领取令牌立即失效，
   不能再出队；资料岗领取/核验与监察员凭原回执领取、交回核对材料均留痕。

存储使用独立 SQLite（``SAMPLING_DB`` 等环境变量可覆盖，默认 ``runtime/sampling.sqlite3``），
风格与 ``app.dispatch_business`` 一致：每次操作一个事务、行工厂为 ``sqlite3.Row``。
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
from contextlib import contextmanager
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Body, HTTPException, Query

router = APIRouter(tags=["采样区间抽检核定"])

#: 异常抽检故障率阈值（百分比）；业务口径为“超过 0.5%”。
DEFAULT_THRESHOLD_PERCENT = 0.5
#: 现场领取租约时长（秒），与业务派发默认 60 分钟一致。
FIELD_LEASE_SECONDS = 3600
RECORDS_LEASE_SECONDS = 3600

#: 现场核对允许登记的结果（班组只能描述核对情况，不能直接认定故障）。
FIELD_ALLOWED_RESULTS = [
    "现场核对完成",
    "现场未发现故障",
    "现场核对情况属实，转资料核验",
    "线索待资料核验",
    "无法现场确认，需资料核验",
]
#: 禁止现场工单填报的“已查证故障”类结论。
FIELD_FORBIDDEN_MARKERS = [
    "已查证故障",
    "查证故障属实",
    "故障已查证",
    "已确认故障",
    "确认故障属实",
    "查证属实",
]

_SCHEMA = """
CREATE TABLE IF NOT EXISTS sample_reports (
    id INTEGER PRIMARY KEY,
    interval_key TEXT NOT NULL,
    elevator_code TEXT NOT NULL,
    interval_no TEXT,
    revision INTEGER NOT NULL,
    kind TEXT NOT NULL,
    report_no TEXT UNIQUE,
    correction_no TEXT,
    based_on_report_no TEXT,
    runs_raw TEXT,
    faults_raw TEXT,
    runs INTEGER,
    faults INTEGER,
    valid INTEGER NOT NULL DEFAULT 0,
    issues TEXT NOT NULL DEFAULT '[]',
    rate_percent REAL,
    bounds TEXT NOT NULL DEFAULT '{}',
    clue TEXT,
    source TEXT,
    signed_by TEXT,
    reason TEXT,
    payload_hash TEXT,
    superseded INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    created_text TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_reports_interval ON sample_reports(interval_key, revision);
CREATE INDEX IF NOT EXISTS idx_reports_correction ON sample_reports(correction_no);

CREATE TABLE IF NOT EXISTS adjudications (
    id INTEGER PRIMARY KEY,
    adjudication_no TEXT UNIQUE NOT NULL,
    case_no TEXT,
    interval_key TEXT NOT NULL,
    report_id INTEGER NOT NULL,
    revision INTEGER NOT NULL,
    elevator_code TEXT NOT NULL,
    runs INTEGER,
    faults INTEGER,
    rate_percent REAL,
    threshold_percent REAL NOT NULL,
    verdict TEXT NOT NULL,
    eligible INTEGER NOT NULL,
    issues TEXT NOT NULL DEFAULT '[]',
    reason TEXT,
    snapshot TEXT NOT NULL DEFAULT '{}',
    inspector TEXT,
    created_at REAL NOT NULL,
    created_text TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_adj_case ON adjudications(case_no);
CREATE INDEX IF NOT EXISTS idx_adj_interval ON adjudications(interval_key);

CREATE TABLE IF NOT EXISTS cases (
    id INTEGER PRIMARY KEY,
    case_no TEXT UNIQUE NOT NULL,
    interval_key TEXT NOT NULL,
    elevator_code TEXT NOT NULL,
    interval_no TEXT,
    root_report_no TEXT NOT NULL,
    root_adjudication_no TEXT NOT NULL,
    current_report_id INTEGER NOT NULL,
    latest_adjudication_no TEXT,
    status TEXT NOT NULL,
    threshold_percent REAL NOT NULL,
    supervise_id INTEGER,
    supervise_ref TEXT,
    payload TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL,
    created_text TEXT NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cases_interval ON cases(interval_key);

CREATE TABLE IF NOT EXISTS spot_checks (
    id INTEGER PRIMARY KEY,
    basis_no TEXT UNIQUE NOT NULL,
    acceptance_no TEXT UNIQUE NOT NULL,
    case_no TEXT UNIQUE NOT NULL,
    interval_key TEXT NOT NULL,
    report_no TEXT NOT NULL,
    snapshot TEXT NOT NULL DEFAULT '{}',
    rate_percent REAL,
    threshold_percent REAL NOT NULL,
    inspector TEXT,
    status TEXT NOT NULL DEFAULT '已签发',
    submitted_at REAL NOT NULL,
    submitted_text TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS field_orders (
    id INTEGER PRIMARY KEY,
    order_no TEXT UNIQUE NOT NULL,
    case_no TEXT UNIQUE NOT NULL,
    acceptance_no TEXT,
    basis_no TEXT,
    interval_key TEXT NOT NULL,
    status TEXT NOT NULL,
    field_qualification TEXT NOT NULL DEFAULT '有效',
    crew TEXT,
    claimer TEXT,
    claim_token TEXT,
    lease_until REAL,
    retired_tokens TEXT NOT NULL DEFAULT '[]',
    claimed_at REAL,
    completed_at REAL,
    result TEXT,
    summary TEXT,
    materials TEXT NOT NULL DEFAULT '[]',
    transfer_reason TEXT,
    transferred_at REAL,
    created_at REAL NOT NULL,
    created_text TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS records_tasks (
    id INTEGER PRIMARY KEY,
    task_no TEXT UNIQUE NOT NULL,
    case_no TEXT UNIQUE NOT NULL,
    status TEXT NOT NULL,
    post TEXT NOT NULL DEFAULT '资料岗',
    assignee TEXT,
    claimer TEXT,
    claim_token TEXT,
    lease_until REAL,
    claimed_at REAL,
    completed_at REAL,
    conclusion TEXT,
    summary TEXT,
    materials TEXT NOT NULL DEFAULT '[]',
    created_at REAL NOT NULL,
    created_text TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS timeline (
    id INTEGER PRIMARY KEY,
    ref_type TEXT NOT NULL,
    ref_key TEXT NOT NULL,
    kind TEXT NOT NULL,
    actor TEXT DEFAULT '',
    detail TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL,
    created_text TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_timeline_ref ON timeline(ref_type, ref_key, id);
"""


# --------------------------------------------------------------------------- #
# 基础工具
# --------------------------------------------------------------------------- #


def _db_path() -> Path:
    raw = (
        os.environ.get("SAMPLING_DB")
        or os.environ.get("SAMPLE_DB")
        or os.environ.get("INTERVAL_DB")
        or os.environ.get("SPOTCHECK_DB")
        or "runtime/sampling.sqlite3"
    )
    path = Path(raw)
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


@contextmanager
def sampling_db():
    """每次请求一个 SQLite 事务；schema 幂等初始化。"""
    conn = sqlite3.connect(_db_path(), timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.executescript(_SCHEMA)
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def now_ts() -> float:
    import time

    return time.time()


def now_text(ts: float | None = None) -> str:
    return datetime.fromtimestamp(ts if ts is not None else now_ts()).strftime("%Y-%m-%d %H:%M:%S")


def gen_no(prefix: str) -> str:
    return f"{prefix}-{datetime.now():%Y%m%d}-{uuid4().hex[:6].upper()}"


def jdump(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, default=str)


def jload(text: Any, default: Any = None) -> Any:
    if text is None:
        return default
    if isinstance(text, (dict, list)):
        return text
    try:
        return json.loads(text)
    except (ValueError, TypeError):
        return default


def row_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
    return dict(row) if row is not None else None


def gv(data: dict[str, Any], *names: str, default: Any = None) -> Any:
    """按别名顺序取第一个出现且非 None 的字段（0 是合法值，不能当缺失）。"""
    for name in names:
        if isinstance(data, dict) and name in data and data[name] is not None:
            return data[name]
    return default


def as_text(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


def as_bool(value: Any, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    return str(value).strip().lower() in {"true", "1", "yes", "y", "是", "提交", "真"}


def parse_count(raw: Any) -> tuple[int | None, str]:
    """返回 (整数或None, 状态 ok/missing/invalid)。"""
    if raw is None:
        return None, "missing"
    if isinstance(raw, bool):
        return None, "invalid"
    if isinstance(raw, int):
        return raw, "ok"
    if isinstance(raw, float):
        return (int(raw), "ok") if raw.is_integer() else (None, "invalid")
    text = str(raw).strip()
    if not text:
        return None, "missing"
    if not re.fullmatch(r"[+-]?\d+", text):
        return None, "invalid"
    return int(text), "ok"


def validate_sample(runs_raw: Any, faults_raw: Any) -> tuple[int | None, int | None, bool, list[dict[str, Any]], float | None]:
    """校验采样值，返回 runs、faults、是否有效、问题项、故障率(%)。

    问题项逐项给出字段名与原因；任何一项不合法都整体“未核定”，不能算作正常。
    """
    issues: list[dict[str, Any]] = []
    runs, runs_state = parse_count(runs_raw)
    if runs_state == "missing":
        issues.append({"字段": "运行次数", "状态": "缺失", "说明": "缺少有效运行次数", "原值": runs_raw})
    elif runs_state == "invalid" or runs is None:
        issues.append({"字段": "运行次数", "状态": "无效", "说明": "运行次数必须是整数", "原值": runs_raw})
    elif runs <= 0:
        issues.append({"字段": "运行次数", "状态": "无效", "说明": "有效运行次数必须大于 0", "原值": runs_raw})

    faults, faults_state = parse_count(faults_raw)
    if faults_state == "missing":
        issues.append({"字段": "故障次数", "状态": "缺失", "说明": "缺少故障次数", "原值": faults_raw})
    elif faults_state == "invalid" or faults is None:
        issues.append({"字段": "故障次数", "状态": "无效", "说明": "故障次数必须是整数", "原值": faults_raw})
    elif faults < 0:
        issues.append({"字段": "故障次数", "状态": "无效", "说明": "故障次数不能为负数", "原值": faults_raw})

    if runs is not None and runs > 0 and faults is not None and faults >= 0 and faults > runs:
        issues.append({
            "字段": "故障次数", "状态": "无效",
            "说明": f"故障次数({faults})不能大于运行次数({runs})", "原值": faults_raw,
        })

    rate = round(faults / runs * 100, 4) if runs and runs > 0 and faults is not None and faults >= 0 else None
    return runs, faults, not issues, issues, rate


def meets_threshold(runs: int | None, faults: int | None, threshold: float) -> bool:
    """严格超过阈值（百分比口径）；用整数交叉相乘避免浮点边界误差。"""
    if not runs or runs <= 0 or faults is None or faults < 0:
        return False
    return faults * 100 > threshold * runs


def payload_hash(*parts: Any) -> str:
    canonical = json.dumps(parts, ensure_ascii=False, sort_keys=True, default=str)
    return sha256(canonical.encode("utf-8")).hexdigest()[:16]


def add_timeline(
    conn: sqlite3.Connection,
    ref_type: str,
    ref_key: str,
    kind: str,
    actor: str = "",
    detail: Any = None,
) -> None:
    ts = now_ts()
    conn.execute(
        "INSERT INTO timeline(ref_type,ref_key,kind,actor,detail,created_at,created_text)"
        " VALUES (?,?,?,?,?,?,?)",
        (ref_type, ref_key, kind, actor or "", jdump(detail or {}), ts, now_text(ts)),
    )


def timeline_for(conn: sqlite3.Connection, case_no: str, interval_key: str) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM timeline WHERE ref_key=? OR (ref_type='interval' AND ref_key=?) "
        "ORDER BY id",
        (case_no, interval_key),
    ).fetchall()
    events = []
    for row in rows:
        item = row_dict(row)
        item["detail"] = jload(item.get("detail"), {})
        events.append(item)
    return events


# --------------------------------------------------------------------------- #
# 区间报告（原报 / 更正版本）
# --------------------------------------------------------------------------- #


def resolve_interval_identity(data: dict[str, Any]) -> tuple[str | None, str | None, str]:
    """从请求中解析电梯、区间编号与稳定区间标识。"""
    elevator = as_text(gv(data, "电梯编号", "elevator_code", "elevator", "电梯")) or None
    interval_no = as_text(gv(
        data, "区间编号", "区间序号", "采样区间编号", "区间名称",
        "interval_no", "interval_id", "interval", "period",
    )) or None
    key = as_text(gv(data, "区间标识", "interval_key", "intervalKey")) or None
    if key:
        if elevator and "::" not in key:
            # 允许调用方只给区间内编号，统一拼成 电梯::区间 身份。
            if key == interval_no:
                key = f"{elevator}::{key}"
        return elevator, interval_no or key.split("::")[-1], key
    if interval_no:
        key = f"{elevator}::{interval_no}" if elevator else interval_no
        return elevator, interval_no, key
    bounds = gv(data, "区间范围", "采样范围", "bounds", "range")
    if bounds:
        key = f"{elevator or 'ELEVATOR'}::{payload_hash(bounds)}"
        return elevator, None, key
    key = f"{elevator or 'ELEVATOR'}::{gen_no('SEG')}"
    return elevator, None, key


def report_to_view(row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
    r = dict(row)
    issues = jload(r.get("issues"), [])
    bounds = jload(r.get("bounds"), {})
    rate = r.get("rate_percent")
    view: dict[str, Any] = {
        "id": r["id"],
        "报告编号": r["report_no"],
        "report_no": r["report_no"],
        "更正编号": r.get("correction_no"),
        "correction_no": r.get("correction_no"),
        "基于原报": r.get("based_on_report_no"),
        "interval_key": r["interval_key"],
        "区间标识": r["interval_key"],
        "电梯编号": r["elevator_code"],
        "elevator_code": r["elevator_code"],
        "区间编号": r.get("interval_no"),
        "interval_no": r.get("interval_no"),
        "revision": r["revision"],
        "版本": r["revision"],
        "kind": r["kind"],
        "报告类型": r["kind"],
        "运行次数": r.get("runs") if r.get("valid") else r.get("runs_raw"),
        "runs": r.get("runs"),
        "运行次数原值": r.get("runs_raw"),
        "故障次数": r.get("faults") if r.get("valid") else r.get("faults_raw"),
        "faults": r.get("faults"),
        "故障次数原值": r.get("faults_raw"),
        "valid": bool(r.get("valid")),
        "有效": bool(r.get("valid")),
        "问题项": issues,
        "缺失项": [i["字段"] for i in issues if i.get("状态") == "缺失"],
        "无效项": [i["字段"] for i in issues if i.get("状态") == "无效"],
        "故障率": (f"{rate}%" if rate is not None else None),
        "fault_rate_percent": rate,
        "区间范围": bounds,
        "bounds": bounds,
        "现场线索": r.get("clue"),
        "clue": r.get("clue"),
        "数据来源": r.get("source"),
        "source": r.get("source"),
        "签出人": r.get("signed_by"),
        "signed_by": r.get("signed_by"),
        "更正原因": r.get("reason"),
        "reason": r.get("reason"),
        "superseded": bool(r.get("superseded")),
        "被替代": bool(r.get("superseded")),
        "created_at": r.get("created_at"),
        "提交时间": r.get("created_text"),
        "created_text": r.get("created_text"),
    }
    return view


def _find_report_by_ref(conn: sqlite3.Connection, ref: str) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM sample_reports WHERE report_no=? OR correction_no=? OR CAST(id AS TEXT)=?",
        (ref, ref, ref),
    ).fetchone()


def submit_report(
    conn: sqlite3.Connection,
    data: dict[str, Any],
    *,
    kind: str,
) -> tuple[dict[str, Any], bool]:
    """登记原报(kind=原报)或更正(kind=更正)。返回 (报告视图, 是否幂等重放)。"""
    elevator, interval_no, key = resolve_interval_identity(data)
    if not elevator:
        raise HTTPException(status_code=400, detail="缺少电梯编号：提交区间数据必须指定「电梯编号」")

    runs_raw = gv(data, "运行次数", "runs", "run_count", "运行次数值")
    faults_raw = gv(data, "故障次数", "faults", "fault_count", "故障次数值")
    bounds = gv(data, "区间范围", "采样范围", "区间边界", "bounds", "range") or {}
    if isinstance(bounds, str):
        bounds = {"描述": bounds}
    clue = as_text(gv(data, "现场线索", "线索", "故障线索", "clue", "clues")) or None
    source = as_text(gv(data, "数据来源", "监测端", "数据来源端", "source")) or None
    signed_by = as_text(gv(data, "签出人", "监测员", "提交人", "signed_by", "operator", "actor")) or None
    reason = as_text(gv(data, "更正原因", "修改原因", "原因", "reason")) or None
    client_report_no = as_text(gv(data, "报告编号", "原报编号", "报告号", "report_no", "report_number")) or None
    correction_no = as_text(gv(data, "更正编号", "改报编号", "更正单号", "correction_no", "correction_id")) or None
    based_on = as_text(gv(data, "基于报告", "原报告编号", "based_on_report_no", "based_on")) or None

    runs, faults, valid, issues, rate = validate_sample(runs_raw, faults_raw)
    content_hash = payload_hash(key, str(runs_raw).strip() if runs_raw is not None else "",
                                str(faults_raw).strip() if faults_raw is not None else "", bounds)
    ts = now_ts()
    text = now_text(ts)

    # 1) 客户端报告号幂等（原报）。
    if client_report_no:
        existing = conn.execute(
            "SELECT * FROM sample_reports WHERE report_no=?", (client_report_no,)
        ).fetchone()
        if existing is not None:
            if existing["payload_hash"] != content_hash:
                raise HTTPException(409, detail=f"报告编号 {client_report_no} 已用于另一份区间数据")
            return report_to_view(existing), True

    # 2) 更正编号幂等：重送同一次更正直接返回原版本，不新增、不计数。
    if kind == "更正" and correction_no:
        existing = conn.execute(
            "SELECT * FROM sample_reports WHERE correction_no=?", (correction_no,)
        ).fetchone()
        if existing is not None:
            if existing["payload_hash"] != content_hash:
                raise HTTPException(409, detail=f"更正编号 {correction_no} 已用于另一份更正内容")
            add_timeline(conn, "interval", key, "更正重送(幂等)", signed_by or "监测端",
                         {"correction_no": correction_no, "report_no": existing["report_no"]})
            return report_to_view(existing), True

    # 3) 更正必须针对已存在的同一时段区间。
    latest = conn.execute(
        "SELECT * FROM sample_reports WHERE interval_key=? ORDER BY revision DESC, id DESC LIMIT 1",
        (key,),
    ).fetchone()
    if kind == "更正" and latest is None:
        raise HTTPException(
            status_code=404,
            detail=f"区间 {key} 尚无原报，更正必须针对同一采样时段的原报提交",
        )

    # 4) 无更正编号时的内容幂等：完全相同的更正内容重送视为同一次改报。
    if kind == "更正" and latest is not None and latest["kind"] == "更正" and latest["payload_hash"] == content_hash:
        add_timeline(conn, "interval", key, "更正重送(幂等)", signed_by or "监测端",
                     {"report_no": latest["report_no"]})
        return report_to_view(latest), True

    revision = (latest["revision"] if latest else 0) + 1
    report_no = client_report_no or gen_no("YB")
    if kind == "更正":
        correction_no = correction_no or gen_no("GZ")
        based_on = based_on or (latest["report_no"] if latest else None)
    else:
        correction_no = None

    cur = conn.execute(
        "INSERT INTO sample_reports("
        "interval_key,elevator_code,interval_no,revision,kind,report_no,correction_no,"
        "based_on_report_no,runs_raw,faults_raw,runs,faults,valid,issues,rate_percent,"
        "bounds,clue,source,signed_by,reason,payload_hash,superseded,created_at,created_text"
        ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (key, elevator, interval_no, revision, kind, report_no, correction_no, based_on,
         None if runs_raw is None else str(runs_raw),
         None if faults_raw is None else str(faults_raw),
         runs, faults, 1 if valid else 0, jdump(issues), rate, jdump(bounds),
         clue, source, signed_by, reason, content_hash, 0, ts, text),
    )
    report_id = cur.lastrowid
    if latest is not None:
        conn.execute("UPDATE sample_reports SET superseded=1 WHERE id=?", (latest["id"],))

    add_timeline(
        conn, "interval", key,
        "监测端签出更正" if kind == "更正" else "提交采样区间原报",
        signed_by or source or "监测端",
        {"report_no": report_no, "revision": revision, "runs": runs_raw, "faults": faults_raw,
         "valid": valid, "issues": issues, "reason": reason, "correction_no": correction_no},
    )
    row = conn.execute("SELECT * FROM sample_reports WHERE id=?", (report_id,)).fetchone()
    return report_to_view(row), False


def list_interval_groups(conn: sqlite3.Connection, elevator: str | None = None,
                         interval_key: str | None = None) -> list[dict[str, Any]]:
    sql = "SELECT * FROM sample_reports WHERE 1=1"
    params: list[Any] = []
    if elevator:
        sql += " AND elevator_code=?"
        params.append(elevator)
    if interval_key:
        sql += " AND interval_key=?"
        params.append(interval_key)
    sql += " ORDER BY interval_key, revision, id"
    rows = conn.execute(sql, params).fetchall()
    groups: dict[str, dict[str, Any]] = {}
    order: list[str] = []
    for row in rows:
        view = report_to_view(row)
        key = row["interval_key"]
        if key not in groups:
            groups[key] = {
                "interval_key": key,
                "区间标识": key,
                "电梯编号": row["elevator_code"],
                "elevator_code": row["elevator_code"],
                "区间编号": row["interval_no"],
                "interval_no": row["interval_no"],
                "revision_count": 0,
                "报告版本": [],
                "原报": None,
                "更正记录": [],
                "effective": None,
                "counted_intervals": 1,
                "计数说明": "原报与同一时段更正只算一份区间，按最新有效版本取值",
            }
            order.append(key)
        g = groups[key]
        g["revision_count"] += 1
        g["报告版本"].append(view)
        if row["kind"] == "原报" and g["原报"] is None:
            g["原报"] = view
        if row["kind"] == "更正":
            g["更正记录"].append(view)
        # 修订号最大者即当前有效版本（无论是否被标记 superseded）。
        if g["effective"] is None or row["revision"] > g["effective"]["revision"]:
            g["effective"] = view
    return [groups[k] for k in order]


# --------------------------------------------------------------------------- #
# 核定与异常核定单 / 抽检依据
# --------------------------------------------------------------------------- #


def create_supervision_order(
    conn: sqlite3.Connection,
    case: dict[str, Any],
    report: dict[str, Any],
    adjudication: dict[str, Any],
    spot: dict[str, Any],
    inspector: str,
) -> dict[str, Any]:
    """把异常核定单与实际采用的区间/抽检依据关联到监察单模块（持久化原数据快照）。"""
    from app.store import store

    elevator_code = case["elevator_code"]
    unit = elevator_code
    for elev in store.rows("elevator"):
        if elev.get("注册代码") == elevator_code:
            unit = elev.get("使用单位") or elevator_code
            break

    snapshot = {
        "电梯编号": elevator_code,
        "区间编号": case.get("interval_no"),
        "区间标识": case["interval_key"],
        "报告编号": report["report_no"],
        "版本": report["revision"],
        "区间范围": report.get("区间范围") or {},
        "运行次数": report.get("runs"),
        "故障次数": report.get("faults"),
        "故障率百分比": report.get("fault_rate_percent"),
        "现场线索": report.get("clue"),
        "数据来源": report.get("source"),
        "提交时间": report.get("created_text"),
    }
    basis = {
        "抽检依据编号": spot["basis_no"],
        "受理号": spot["acceptance_no"],
        "核定单号": case["case_no"],
        "阈值百分比": spot["threshold_percent"],
        "采用故障率百分比": spot["rate_percent"],
        "签发监察员": inspector,
        "签发时间": spot["submitted_text"],
    }
    with store.edit("supervise"):
        rows = store.rows("supervise")
        existing = next((r for r in rows if r.get("关联核定单号") == case["case_no"]), None)
        if existing is not None:
            return {
                "id": existing.get("id"),
                "任务编号": existing.get("任务编号"),
                "entry": existing,
                "replayed": True,
            }
        sup_id = max((int(r.get("id", 0)) for r in rows), default=0) + 1
        task_no = gen_no("SUP")
        order = {
            "id": sup_id,
            "status": "已确认",
            "pending": False,
            "abnormal": True,
            "任务编号": task_no,
            "监察对象": unit,
            "监察内容": (
                f"按采样区间核定异常抽检：{case.get('interval_no') or case['interval_key']} "
                f"采用 {snapshot['运行次数']} 次运行、{snapshot['故障次数']} 次故障，"
                f"故障率 {snapshot['故障率百分比']}%，超过 {spot['threshold_percent']}% 阈值"
            ),
            "监察人员": inspector or "监察员",
            "监察日期": datetime.now().strftime("%Y-%m-%d"),
            "监察结论": "已签发抽检依据与受理号，按异常核定单原号流转现场/资料核验",
            "整改要求": "",
            # —— 关联与不可变依据 ——
            "关联核定单号": case["case_no"],
            "关联受理号": spot["acceptance_no"],
            "抽检依据编号": spot["basis_no"],
            "实际采用区间": snapshot,
            "采用运行数据": snapshot,
            "提交抽检时原数据": snapshot,
            "原数据快照": snapshot,
            "抽检依据": basis,
            "工作流转": {
                "当前阶段": "待现场领取",
                "继续办理方": "现场班组",
                "现场工单号": case.get("field_order_no"),
            },
        }
        rows.append(order)
        return {"id": sup_id, "任务编号": task_no, "entry": order, "replayed": False}


def patch_supervision_link(case_no: str, **changes: Any) -> None:
    """更新监察单上的流转/更正结论字段；原数据快照与抽检依据保持不动。"""
    from app.store import store

    with store.edit("supervise"):
        for row in store.rows("supervise"):
            if row.get("关联核定单号") == case_no:
                row.update(changes)
                break


def get_case_row(conn: sqlite3.Connection, case_no: str) -> sqlite3.Row | None:
    return conn.execute("SELECT * FROM cases WHERE case_no=?", (case_no,)).fetchone()


def get_case_by_any_ref(conn: sqlite3.Connection, ref: str) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT c.* FROM cases c LEFT JOIN spot_checks s ON s.case_no=c.case_no "
        "LEFT JOIN field_orders f ON f.case_no=c.case_no "
        "WHERE c.case_no=? OR c.case_no IN (SELECT case_no FROM spot_checks WHERE acceptance_no=? OR basis_no=?) "
        "OR f.order_no=? OR c.supervise_ref=?",
        (ref, ref, ref, ref, ref),
    ).fetchone()


def ensure_spot_check_and_field(
    conn: sqlite3.Connection,
    case_row: sqlite3.Row,
    report: dict[str, Any],
    adjudication: dict[str, Any],
    inspector: str,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any], bool]:
    """为合格核定单幂等签发抽检依据/受理号、创建监察单关联与唯一现场工单。

    返回 (spot, field, supervision, created)；已存在时 created=False。
    """
    case = dict(case_row)
    existing_spot = conn.execute(
        "SELECT * FROM spot_checks WHERE case_no=?", (case["case_no"],)
    ).fetchone()
    if existing_spot is not None:
        spot = row_dict(existing_spot)
        spot["snapshot"] = jload(spot.get("snapshot"), {})
        field_row = conn.execute(
            "SELECT * FROM field_orders WHERE case_no=?", (case["case_no"],)
        ).fetchone()
        field = row_dict(field_row)
        if field:
            field["retired_tokens"] = jload(field.get("retired_tokens"), [])
            field["materials"] = jload(field.get("materials"), [])
        sup = None
        if case.get("supervise_id"):
            from app.store import store
            sup_entry = store.find("supervise", case["supervise_id"])
            sup = {"id": case["supervise_id"], "任务编号": (sup_entry or {}).get("任务编号")}
        return spot, field or {}, sup or {}, False

    ts = now_ts()
    text = now_text(ts)
    basis_no = gen_no("YJ")
    acceptance_no = gen_no("SL")
    snapshot = {
        "case_no": case["case_no"],
        "interval_key": case["interval_key"],
        "elevator_code": case["elevator_code"],
        "interval_no": case.get("interval_no"),
        "report_no": report["report_no"],
        "revision": report["revision"],
        "运行次数": report.get("runs"),
        "故障次数": report.get("faults"),
        "故障率百分比": report.get("fault_rate_percent"),
        "阈值百分比": case["threshold_percent"],
        "现场线索": report.get("clue"),
        "区间范围": report.get("区间范围") or {},
        "提交时间": report.get("created_text"),
    }
    conn.execute(
        "INSERT INTO spot_checks(basis_no,acceptance_no,case_no,interval_key,report_no,snapshot,"
        "rate_percent,threshold_percent,inspector,status,submitted_at,submitted_text) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (basis_no, acceptance_no, case["case_no"], case["interval_key"], report["report_no"],
         jdump(snapshot), report.get("fault_rate_percent"), case["threshold_percent"],
         inspector or "监察员", "已签发", ts, text),
    )
    order_no = gen_no("XC")
    conn.execute(
        "INSERT INTO field_orders(order_no,case_no,acceptance_no,basis_no,interval_key,status,"
        "field_qualification,retired_tokens,materials,created_at,created_text) "
        "VALUES (?,?,?,?,?,'待领取','有效','[]','[]',?,?)",
        (order_no, case["case_no"], acceptance_no, basis_no, case["interval_key"], ts, text),
    )
    add_timeline(conn, "case", case["case_no"], "签发抽检依据并受理", inspector or "监察员", {
        "basis_no": basis_no, "acceptance_no": acceptance_no, "field_order_no": order_no,
        "report_no": report["report_no"], "rate_percent": report.get("fault_rate_percent"),
    })

    spot = {
        "basis_no": basis_no, "acceptance_no": acceptance_no, "case_no": case["case_no"],
        "interval_key": case["interval_key"], "report_no": report["report_no"],
        "snapshot": snapshot, "rate_percent": report.get("fault_rate_percent"),
        "threshold_percent": case["threshold_percent"], "inspector": inspector or "监察员",
        "status": "已签发", "submitted_at": ts, "submitted_text": text,
        "抽检依据编号": basis_no, "受理号": acceptance_no,
    }
    field = {
        "order_no": order_no, "case_no": case["case_no"], "status": "待领取",
        "field_qualification": "有效", "acceptance_no": acceptance_no, "basis_no": basis_no,
    }

    sup = create_supervision_order(conn, {**case, "field_order_no": order_no}, report,
                                   adjudication, spot, inspector)
    conn.execute(
        "UPDATE cases SET status='已受理', supervise_id=?, supervise_ref=?, updated_at=? WHERE case_no=?",
        (sup["id"], sup["任务编号"], ts, case["case_no"]),
    )
    add_timeline(conn, "case", case["case_no"], "关联监察单", inspector or "监察员",
                 {"supervise_id": sup["id"], "任务编号": sup["任务编号"]})
    return spot, field, sup, True


def adjudicate_report(
    conn: sqlite3.Connection,
    report: dict[str, Any],
    *,
    inspector: str = "",
    threshold: float = DEFAULT_THRESHOLD_PERCENT,
    issue_spot_check: bool = True,
) -> dict[str, Any]:
    """对一个确定的报告版本执行核定；合格时幂等创建/复用异常核定单与抽检流转。"""
    ts = now_ts()
    text = now_text(ts)
    runs = report.get("runs")
    faults = report.get("faults")
    issues = report.get("问题项") or []
    valid = bool(report.get("valid"))
    rate = report.get("fault_rate_percent")
    eligible = valid and meets_threshold(runs, faults, threshold)

    if not valid:
        verdict = "未核定"
        reason = "区间数据未通过有效性核定：" + "；".join(
            f"{i.get('字段')}{i.get('状态')}（{i.get('说明')}）" for i in issues
        ) + "。该记录不能计为正常，待补正后重新核定。"
    elif eligible:
        verdict = "具备送检资格"
        reason = f"有效运行 {runs} 次、故障 {faults} 次，故障率 {rate}%，严格超过阈值 {threshold}%，可提交异常抽检。"
    else:
        verdict = "不具备送检资格"
        reason = f"有效运行 {runs} 次、故障 {faults} 次，故障率 {rate}%，未超过阈值 {threshold}%，不发起异常抽检。"

    adj_no = gen_no("HDJ")
    snapshot = {
        "adjudication_no": adj_no,
        "interval_key": report["interval_key"],
        "elevator_code": report["elevator_code"],
        "interval_no": report.get("interval_no"),
        "report_no": report["report_no"],
        "revision": report["revision"],
        "kind": report.get("kind"),
        "runs": runs, "faults": faults, "rate_percent": rate,
        "threshold_percent": threshold,
        "issues": issues, "verdict": verdict,
        "clue": report.get("clue"),
        "created_text": text,
    }
    cur = conn.execute(
        "INSERT INTO adjudications(adjudication_no,case_no,interval_key,report_id,revision,"
        "elevator_code,runs,faults,rate_percent,threshold_percent,verdict,eligible,issues,"
        "reason,snapshot,inspector,created_at,created_text) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (adj_no, None, report["interval_key"], report["id"], report["revision"],
         report["elevator_code"], runs, faults, rate, threshold, verdict,
         1 if eligible else 0, jdump(issues), reason, jdump(snapshot), inspector or "", ts, text),
    )
    adj_id = cur.lastrowid
    add_timeline(conn, "interval", report["interval_key"], f"核定结论：{verdict}", inspector or "核定服务",
                 {"adjudication_no": adj_no, "report_no": report["report_no"],
                  "rate_percent": rate, "eligible": eligible, "issues": issues})

    existing_case = conn.execute(
        "SELECT * FROM cases WHERE interval_key=? ORDER BY id LIMIT 1",
        (report["interval_key"],),
    ).fetchone()

    result: dict[str, Any] = {
        "adjudication_id": adj_id,
        "adjudication_no": adj_no,
        "核定编号": adj_no,
        "case_no": None,
        "核定单号": None,
        "异常核定单号": None,
        "verdict": verdict,
        "核定结论": verdict,
        "eligible": eligible,
        "送检资格": eligible,
        "valid": valid,
        "issues": issues,
        "问题项": issues,
        "缺失项": [i["字段"] for i in issues if i.get("状态") == "缺失"],
        "无效项": [i["字段"] for i in issues if i.get("状态") == "无效"],
        "reason": reason,
        "说明": reason,
        "rate_percent": rate,
        "fault_rate_percent": rate,
        "threshold_percent": threshold,
        "runs": runs, "faults": faults,
        "snapshot": snapshot,
        "created_text": text,
        "case": None, "spot_check": None, "field_order": None, "supervision_order": None,
        "replayed": False,
    }

    if eligible:
        if existing_case is None:
            case_no = gen_no("HD")
            case_ts = now_ts()
            conn.execute(
                "INSERT INTO cases(case_no,interval_key,elevator_code,interval_no,root_report_no,"
                "root_adjudication_no,current_report_id,latest_adjudication_no,status,"
                "threshold_percent,payload,created_at,created_text,updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (case_no, report["interval_key"], report["elevator_code"], report.get("interval_no"),
                 report["report_no"], adj_no, report["id"], adj_no,
                 "已核定", threshold, "{}", case_ts, text, case_ts),
            )
            case_row = get_case_row(conn, case_no)
            add_timeline(conn, "case", case_no, "生成异常核定单（原号）", inspector or "监察员",
                         {"root_report_no": report["report_no"], "adjudication_no": adj_no})
        else:
            case_row = existing_case
            case_no = case_row["case_no"]
            conn.execute(
                "UPDATE cases SET current_report_id=?, latest_adjudication_no=?, updated_at=? WHERE case_no=?",
                (report["id"], adj_no, ts, case_no),
            )
            add_timeline(conn, "case", case_no, "更正后重新核定", inspector or "监察员",
                         {"adjudication_no": adj_no, "report_no": report["report_no"],
                          "verdict": verdict, "rate_percent": rate})

        conn.execute("UPDATE adjudications SET case_no=? WHERE id=?", (case_no, adj_id))
        result["case_no"] = case_no
        result["核定单号"] = case_no
        result["异常核定单号"] = case_no
        result["case"] = {"case_no": case_no, "status": case_row["status"]}

        if issue_spot_check:
            spot, field, sup, created = ensure_spot_check_and_field(
                conn, case_row, report, result, inspector
            )
            result["replayed"] = not created
            result["spot_check"] = {
                "basis_no": spot.get("basis_no"), "抽检依据编号": spot.get("basis_no"),
                "acceptance_no": spot.get("acceptance_no"), "受理号": spot.get("acceptance_no"),
                "status": spot.get("status", "已签发"),
                "submitted_text": spot.get("submitted_text"),
            }
            result["field_order"] = {
                "order_no": field.get("order_no"), "现场工单号": field.get("order_no"),
                "status": field.get("status", "待领取"),
            }
            result["supervision_order"] = {
                "id": sup.get("id"), "任务编号": sup.get("任务编号"),
            }
        # issue_spot_check=False 时案件保持创建时的「已核定」；
        # 已签发过依据的既有案件状态（如「已受理」）不得被重新核定降级。
    else:
        # 不合格/未核定：若该区间已有合格原案（典型为更正后结论变化），挂接最新结论但不动原依据。
        if existing_case is not None:
            case_no = existing_case["case_no"]
            conn.execute(
                "UPDATE cases SET current_report_id=?, latest_adjudication_no=?, updated_at=? WHERE case_no=?",
                (report["id"], adj_no, ts, case_no),
            )
            conn.execute("UPDATE adjudications SET case_no=? WHERE id=?", (case_no, adj_id))
            add_timeline(conn, "case", case_no, f"更正后区间结论：{verdict}", inspector or "核定服务",
                         {"adjudication_no": adj_no, "rate_percent": rate})
            result["case_no"] = case_no
            result["核定单号"] = case_no
            result["异常核定单号"] = case_no
            spot_row = conn.execute(
                "SELECT * FROM spot_checks WHERE case_no=?", (case_no,)
            ).fetchone()
            if spot_row:
                spot_d = row_dict(spot_row)
                result["spot_check"] = {
                    "basis_no": spot_d["basis_no"], "抽检依据编号": spot_d["basis_no"],
                    "acceptance_no": spot_d["acceptance_no"], "受理号": spot_d["acceptance_no"],
                    "status": spot_d["status"], "note": "原抽检依据仍按原报保留",
                }
            field_row = conn.execute("SELECT * FROM field_orders WHERE case_no=?", (case_no,)).fetchone()
            if field_row:
                result["field_order"] = {"order_no": field_row["order_no"], "status": field_row["status"]}

    return result


def resolve_report_for_adjudication(conn: sqlite3.Connection, data: dict[str, Any]) -> dict[str, Any] | None:
    """按报告号/核定单/区间引用定位待核定版本；找不到且无内联数据时返回 None。"""
    report_ref = gv(data, "报告编号", "原报编号", "报告号", "report_no", "report_number", "report_id")
    if report_ref is not None:
        row = _find_report_by_ref(conn, str(report_ref))
        if row is None and str(report_ref).isdigit():
            row = conn.execute("SELECT * FROM sample_reports WHERE id=?", (int(report_ref),)).fetchone()
        if row:
            return report_to_view(row)

    case_ref = gv(data, "核定单号", "异常核定单号", "case_no", "case_number")
    if case_ref:
        case_row = get_case_by_any_ref(conn, str(case_ref))
        if case_row:
            row = conn.execute(
                "SELECT * FROM sample_reports WHERE id=?", (case_row["current_report_id"],)
            ).fetchone()
            if row:
                return report_to_view(row)

    interval_key = gv(data, "区间标识", "interval_key")
    elevator = as_text(gv(data, "电梯编号", "elevator_code")) or None
    interval_no = as_text(gv(data, "区间编号", "区间序号", "interval_no")) or None
    if interval_key or interval_no:
        if not interval_key and elevator and interval_no:
            interval_key = f"{elevator}::{interval_no}"
        row = conn.execute(
            "SELECT * FROM sample_reports WHERE interval_key=? ORDER BY revision DESC, id DESC LIMIT 1",
            (interval_key,),
        ).fetchone()
        if row:
            return report_to_view(row)

    # 找不到已有版本：只要带电梯编号就按内联采样登记原报并核定，
    # 由有效性校验产出“未核定 + 缺项”，而不是把无效数据当成正常。
    if as_text(gv(data, "电梯编号", "elevator_code")):
        return None
    raise HTTPException(
        status_code=404,
        detail="未找到指定采样区间的报告：请提供区间标识/区间编号（含电梯编号）、报告编号或核定单号，"
               "或直接在请求中携带电梯编号与运行/故障次数",
    )


# --------------------------------------------------------------------------- #
# 案件聚合视图
# --------------------------------------------------------------------------- #


def case_view(conn: sqlite3.Connection, case_no_or_row: str | sqlite3.Row) -> dict[str, Any]:
    if isinstance(case_no_or_row, str):
        case_row = get_case_by_any_ref(conn, case_no_or_row)
        if case_row is None:
            raise HTTPException(404, detail=f"异常核定单 {case_no_or_row} 不存在")
    else:
        case_row = case_no_or_row
    case = dict(case_row)
    case_no = case["case_no"]

    root_report_row = conn.execute(
        "SELECT * FROM sample_reports WHERE report_no=?", (case["root_report_no"],)
    ).fetchone()
    current_row = conn.execute(
        "SELECT * FROM sample_reports WHERE id=?", (case["current_report_id"],)
    ).fetchone()
    revisions = [report_to_view(r) for r in conn.execute(
        "SELECT * FROM sample_reports WHERE interval_key=? ORDER BY revision, id",
        (case["interval_key"],),
    ).fetchall()]
    adj_rows = conn.execute(
        "SELECT * FROM adjudications WHERE case_no=? ORDER BY id", (case_no,)
    ).fetchall()
    adjudications = []
    for r in adj_rows:
        item = row_dict(r)
        item["snapshot"] = jload(item.get("snapshot"), {})
        item["issues"] = jload(item.get("issues"), [])
        adjudications.append(item)

    spot_row = conn.execute("SELECT * FROM spot_checks WHERE case_no=?", (case_no,)).fetchone()
    spot = None
    if spot_row:
        spot = row_dict(spot_row)
        spot["snapshot"] = jload(spot.get("snapshot"), {})
        spot["受理号"] = spot["acceptance_no"]
        spot["抽检依据编号"] = spot["basis_no"]
        spot["核定单号"] = spot["case_no"]
        spot["签发时间"] = spot.get("submitted_text")

    field_row = conn.execute("SELECT * FROM field_orders WHERE case_no=?", (case_no,)).fetchone()
    field = None
    if field_row:
        field = row_dict(field_row)
        field["retired_tokens"] = jload(field.get("retired_tokens"), [])
        field["materials"] = jload(field.get("materials"), [])
        field["现场工单号"] = field["order_no"]
        field["状态"] = field["status"]
        field["现场资格"] = field["field_qualification"]
        field["领取班组"] = field.get("crew")
        field["领取人"] = field.get("claimer")
        field["核对结果"] = field.get("result")
        if field.get("claim_token"):
            field["lease_valid"] = (field.get("lease_until") or 0) > now_ts()

    records_row = conn.execute("SELECT * FROM records_tasks WHERE case_no=?", (case_no,)).fetchone()
    records = None
    if records_row:
        records = row_dict(records_row)
        records["materials"] = jload(records.get("materials"), [])
        records["资料任务号"] = records["task_no"]
        records["状态"] = records["status"]
        records["办理岗位"] = records.get("post")
        records["办理人"] = records.get("assignee")
        records["核验结论"] = records.get("conclusion")
        if records.get("claim_token"):
            records["lease_valid"] = (records.get("lease_until") or 0) > now_ts()

    events = timeline_for(conn, case_no, case["interval_key"])

    material_items: list[dict[str, Any]] = []
    receipts: list[dict[str, Any]] = []
    for ev in events:
        detail = ev.get("detail") or {}
        if ev["kind"] == "登记核对材料":
            for item in detail.get("items", []):
                if isinstance(item, str):
                    item = {"材料": item}
                material_items.append({**item, "登记人": ev.get("actor"), "登记时间": ev.get("created_text")})
        if ev["kind"] in ("监察员领取核对材料", "监察员交回核对材料"):
            receipts.append({
                "动作": "领取" if "领取" in ev["kind"] else "交回",
                "回执号": detail.get("receipt_no"),
                "监察员": ev.get("actor"),
                "备注": detail.get("note", ""),
                "时间": ev.get("created_text"),
            })
    material_status = "无材料"
    held_by = None
    if receipts:
        last = receipts[-1]["动作"]
        material_status = "监察员已领取核对材料" if last == "领取" else "监察员已交回核对材料"
        held_by = receipts[-1]["监察员"] if last == "领取" else None
    elif material_items:
        material_status = "材料已登记，待监察员凭原回执领取"

    # 当前工作由谁继续。
    if field and field["status"] == "现场核对中":
        continues_by = f"现场班组：{field.get('crew') or field.get('claimer') or '已领取班组'}"
        stage = "现场核对中"
    elif field and field["status"] == "待领取":
        continues_by = "现场班组（待凭核定单原号领取）"
        stage = "待现场领取"
    elif field and field["status"] == "已转资料核验":
        if records and records["status"] == "资料核验中":
            continues_by = f"资料岗：{records.get('assignee') or records.get('claimer') or '资料核验人员'}"
            stage = "资料核验中"
        elif records and records["status"] == "核验完成":
            continues_by = f"资料岗：{records.get('assignee') or records.get('claimer') or '资料岗'}（已完成核验）"
            stage = "资料核验完成"
        else:
            continues_by = "资料岗（待领取）"
            stage = "已转资料核验"
    elif field and field["status"] == "现场核对完成":
        continues_by = f"现场班组已完成核对：{field.get('crew') or ''}"
        stage = "现场核对完成"
    elif records and records["status"] == "核验完成":
        continues_by = f"资料岗：{records.get('assignee') or records.get('claimer') or '资料岗'}（已完成核验）"
        stage = "资料核验完成"
    else:
        continues_by = "待分派"
        stage = case["status"]

    # 同电梯其他时段（证明前段故障不被本段改报抹掉）。
    sibling_groups = [
        g for g in list_interval_groups(conn, elevator=case["elevator_code"])
        if g["interval_key"] != case["interval_key"]
    ]
    elevator_intervals = list_interval_groups(conn, elevator=case["elevator_code"])
    eff_runs = sum((g["effective"] or {}).get("runs") or 0 for g in elevator_intervals)
    eff_faults = sum((g["effective"] or {}).get("faults") or 0 for g in elevator_intervals)

    root_report = report_to_view(root_report_row) if root_report_row else None
    current_report = report_to_view(current_row) if current_row else None
    original_adjudication = next(
        (a for a in adjudications if a["adjudication_no"] == case["root_adjudication_no"]),
        adjudications[0] if adjudications else None,
    )
    latest_adjudication = adjudications[-1] if adjudications else None
    corrected_conclusion = None
    if current_report and root_report and current_report["id"] != root_report["id"]:
        corrected_conclusion = {
            "报告编号": current_report["report_no"],
            "更正编号": current_report.get("更正编号"),
            "版本": current_report["revision"],
            "运行次数": current_report.get("runs"),
            "故障次数": current_report.get("faults"),
            "故障率百分比": current_report.get("fault_rate_percent"),
            "核定结论": (latest_adjudication or {}).get("verdict"),
            "原因": (latest_adjudication or {}).get("reason"),
            "更正原因": current_report.get("reason"),
            "签出人": current_report.get("signed_by"),
            "时间": current_report.get("created_text"),
        }

    supervision = None
    if case.get("supervise_id"):
        from app.store import store

        supervision = store.find("supervise", int(case["supervise_id"]))

    return {
        "ok": True,
        "case_no": case_no,
        "核定单号": case_no,
        "异常核定单号": case_no,
        "status": case["status"],
        "案件阶段": stage,
        "current_owner": continues_by,
        "这项工作由谁继续": continues_by,
        "elevator_code": case["elevator_code"],
        "电梯编号": case["elevator_code"],
        "interval_key": case["interval_key"],
        "区间编号": case.get("interval_no"),
        "threshold_percent": case["threshold_percent"],
        "created_text": case.get("created_text"),
        # 提交抽检时的原数据（冻结快照，永不被更正覆盖）。
        "original_data": root_report,
        "提交抽检时原数据": root_report,
        "原数据快照": (spot or {}).get("snapshot") or (original_adjudication or {}).get("snapshot"),
        "original_adjudication": original_adjudication,
        "原抽检依据": spot,
        "spot_check": spot,
        "抽检依据": {
            "抽检依据编号": (spot or {}).get("basis_no"),
            "受理号": (spot or {}).get("acceptance_no"),
            "签发时间": (spot or {}).get("submitted_text"),
            "采用区间": (spot or {}).get("snapshot"),
            "状态": (spot or {}).get("status"),
        } if spot else None,
        # 更正后的区间结论。
        "current_data": current_report,
        "当前有效区间": current_report,
        "corrected_conclusion": corrected_conclusion,
        "更正后的区间结论": corrected_conclusion,
        "adjudications": adjudications,
        "revisions": revisions,
        "报告版本": revisions,
        "field_order": field,
        "现场工单": field,
        "records_task": records,
        "资料核验任务": records,
        "materials": {"items": material_items, "receipts": receipts, "status": material_status,
                       "holder": held_by},
        "核对材料": {"清单": material_items, "回执记录": receipts, "状态": material_status, "持有": held_by},
        "supervision_order": supervision,
        "监察单": supervision,
        "same_elevator_intervals": elevator_intervals,
        "同梯各时段": elevator_intervals,
        "other_intervals": sibling_groups,
        "elevator_effective_totals": {"runs": eff_runs, "faults": eff_faults,
                                      "fault_rate_percent": round(eff_faults / eff_runs * 100, 4) if eff_runs else None},
        "timeline": events,
        "流转记录": events,
        "rules": {
            "threshold_percent": DEFAULT_THRESHOLD_PERCENT,
            "field_allowed_results": FIELD_ALLOWED_RESULTS,
            "field_forbidden_markers": FIELD_FORBIDDEN_MARKERS,
            "dedup": "原报与同一时段更正计一份；重送更正幂等不重复计数；同一次改报不产生第二张有效现场单",
        },
    }


# --------------------------------------------------------------------------- #
# 请求处理：区间登记 / 更正 / 核定 / 抽检签发
# --------------------------------------------------------------------------- #


@router.post("/api/sampling/intervals", summary="提交指定采样区间的监测原报")
@router.post("/api/sampling/interval-reports", include_in_schema=False)
@router.post("/api/sampling/reports", include_in_schema=False)
@router.post("/api/sampling/monitoring-reports", include_in_schema=False)
def submit_interval(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
    """监测端按采样区间提交原报；无效值原样保留并在校验结果中列明问题项。"""
    with sampling_db() as conn:
        view, replayed = submit_report(conn, payload, kind="原报")
        return {"ok": True, "replayed": replayed, "report": view, "区间报告": view,
                "message": "区间原报已登记" if not replayed else "相同报告编号/内容已登记，按原记录返回"}


@router.post("/api/sampling/corrections", summary="监测端签出同一时段的更正（改报）")
@router.post("/api/sampling/correction", include_in_schema=False)
@router.post("/api/sampling/correct", include_in_schema=False)
@router.post("/api/sampling/interval-corrections", include_in_schema=False)
def submit_correction(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
    """对同一采样时段签出更正：新增版本但区间只算一份；重送幂等。"""
    inspector = as_text(gv(payload, "监察员", "operator"))
    threshold = float(gv(payload, "故障率阈值", "threshold_percent", default=DEFAULT_THRESHOLD_PERCENT)
                      or DEFAULT_THRESHOLD_PERCENT)
    with sampling_db() as conn:
        view, replayed = submit_report(conn, payload, kind="更正")
        adj = adjudicate_report(conn, view, inspector=inspector or "监测端核定", threshold=threshold)
        case_no = adj.get("case_no") or view["interval_key"]
        case_view_data = case_view(conn, adj["case_no"]) if adj.get("case_no") else None
        if adj.get("case_no"):
            corrected = {
                "verdict": adj["verdict"], "核定结论": adj["verdict"],
                "eligible": adj["eligible"], "送检资格": adj["eligible"],
                "rate_percent": adj["rate_percent"],
                "fault_rate_percent": adj["rate_percent"],
                "故障率百分比": adj["rate_percent"],
                "运行次数": view.get("runs"), "故障次数": view.get("faults"),
                "reason": adj["reason"], "说明": adj["reason"],
                "问题项": adj["问题项"],
                "更正编号": view.get("correction_no"),
                "签出人": view.get("signed_by"),
                "时间": view.get("created_text"),
            }
            patch_supervision_link(
                adj["case_no"],
                更正后区间结论=corrected,
                工作流转={"当前阶段": case_view_data["案件阶段"], "继续办理方": case_view_data["current_owner"],
                          "现场工单号": (case_view_data.get("field_order") or {}).get("order_no")},
            )
        return {
            "ok": True,
            "replayed": replayed,
            "correction": view,
            "更正报告": view,
            "adjudication": {k: adj[k] for k in (
                "adjudication_no", "核定编号", "case_no", "核定单号", "verdict", "核定结论",
                "eligible", "送检资格", "rate_percent", "reason", "问题项", "缺失项", "无效项")},
            "corrected_conclusion": {
                "运行次数": view.get("runs"), "故障次数": view.get("faults"),
                "故障率百分比": view.get("fault_rate_percent"),
                "核定结论": adj["verdict"], "说明": adj["reason"],
            },
            "case": case_view_data,
            "message": ("更正为重送，未新增版本、未重复计数" if replayed
                        else "更正已签出并生成更正后区间结论；原报快照与已签发依据保留"),
        }


@router.post("/api/sampling/adjudicate", summary="按采样区间核定异常并判定送检资格")
@router.post("/api/sampling/adjudicate-anomaly", include_in_schema=False)
@router.post("/api/sampling/verify-anomaly", include_in_schema=False)
@router.post("/api/sampling/verify", include_in_schema=False)
@router.post("/api/sample/adjudicate", include_in_schema=False)
@router.post("/api/spot-check/adjudicate", include_in_schema=False)
def adjudicate(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
    """核心入口：按指定采样区间核定异常。

    - 校验有效运行次数与故障次数，缺项/无效逐项说明，结论为“未核定”，不算正常；
    - 故障率严格超过阈值（默认 0.5%）才具备送检资格；
    - 合格时生成异常核定单原号、抽检依据与受理号，创建/关联监察单并冻结原数据；
    - 对已更正区间默认核定最新版本，不会再按旧的 1% 重复发起抽检。
    """
    inspector = as_text(gv(payload, "监察员", "提交人", "inspector", "operator")) or "监察员"
    threshold_raw = gv(payload, "故障率阈值", "阈值百分比", "threshold_percent", "threshold")
    try:
        threshold = float(threshold_raw) if threshold_raw is not None else DEFAULT_THRESHOLD_PERCENT
    except (TypeError, ValueError):
        raise HTTPException(400, detail="故障率阈值必须是数值（百分比，如 0.5 表示 0.5%）")
    issue = as_bool(gv(payload, "提交抽检", "签发抽检依据", "issue_spot_check", "auto_submit"), True)

    with sampling_db() as conn:
        report = resolve_report_for_adjudication(conn, payload)
        if report is None:
            # 内联数据：先登记为该区间原报，再核定。
            report, _ = submit_report(conn, payload, kind="原报")
        adj = adjudicate_report(conn, report, inspector=inspector, threshold=threshold,
                                issue_spot_check=issue)
        detail = case_view(conn, adj["case_no"]) if adj.get("case_no") else None
        return {
            "ok": True,
            **{k: v for k, v in adj.items() if k not in ("case",)},
            "case_detail": detail,
            "message": adj["reason"],
        }


@router.post("/api/sampling/spot-checks", summary="按异常核定单提交抽检并签发受理号")
@router.post("/api/sampling/spot-check", include_in_schema=False)
def submit_spot_check(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
    """对已合格的核定单签发抽检依据/受理号；同一核定单幂等，不产生第二张现场单。"""
    inspector = as_text(gv(payload, "监察员", "inspector", "operator")) or "监察员"
    case_ref = gv(payload, "核定单号", "异常核定单号", "case_no", "case_number")
    if case_ref is None:
        # 也允许直接给区间/报告，先核定。
        with sampling_db() as conn:
            report = resolve_report_for_adjudication(conn, payload)
            if report is None:
                report, _ = submit_report(conn, payload, kind="原报")
            adj = adjudicate_report(conn, report, inspector=inspector, issue_spot_check=True)
            if not adj["eligible"]:
                raise HTTPException(409, detail=adj["reason"])
            return {"ok": True, "spot_check": adj["spot_check"], "case_no": adj["case_no"],
                    "case_detail": case_view(conn, adj["case_no"])}
    with sampling_db() as conn:
        case_row = get_case_by_any_ref(conn, str(case_ref))
        if case_row is None:
            raise HTTPException(404, detail=f"异常核定单 {case_ref} 不存在，请先调用核定接口")
        spot_row = conn.execute("SELECT * FROM spot_checks WHERE case_no=?", (case_row["case_no"],)).fetchone()
        if spot_row is not None:
            spot = row_dict(spot_row)
            return {"ok": True, "replayed": True, "spot_check": {
                "basis_no": spot["basis_no"], "抽检依据编号": spot["basis_no"],
                "acceptance_no": spot["acceptance_no"], "受理号": spot["acceptance_no"],
                "status": spot["status"], "submitted_text": spot["submitted_text"]},
                "case_no": case_row["case_no"],
                "message": "该核定单已签发抽检依据与受理号，按原号返回，不重复签发"}
        current = report_to_view(conn.execute(
            "SELECT * FROM sample_reports WHERE id=?", (case_row["current_report_id"],)).fetchone())
        if not current.get("valid") or not meets_threshold(
            current.get("runs"), current.get("faults"), case_row["threshold_percent"]
        ):
            raise HTTPException(
                409,
                detail=f"该区间最新有效结论为「{('未核定' if not current.get('valid') else '不具备送检资格')}」"
                       f"（{current.get('fault_rate_percent')}%），不能按已被更正的旧故障率发起新抽检；"
                       f"原已签发依据仍按原报保留",
            )
        adj_row = conn.execute(
            "SELECT * FROM adjudications WHERE case_no=? ORDER BY id DESC LIMIT 1",
            (case_row["case_no"],),
        ).fetchone()
        adj = row_dict(adj_row) if adj_row else {"verdict": "具备送检资格"}
        spot, field, sup, created = ensure_spot_check_and_field(conn, case_row, current, adj, inspector)
        return {"ok": True, "replayed": not created, "spot_check": {
            "basis_no": spot["basis_no"], "抽检依据编号": spot["basis_no"],
            "acceptance_no": spot["acceptance_no"], "受理号": spot["acceptance_no"],
            "status": spot["status"]},
            "field_order": {"order_no": field.get("order_no"), "status": field.get("status")},
            "supervision_order": {"id": sup.get("id"), "任务编号": sup.get("任务编号")},
            "case_no": case_row["case_no"],
            "message": "抽检已提交，抽检依据与受理号已签发，现场工单待领取"}


# --------------------------------------------------------------------------- #
# 查询接口
# --------------------------------------------------------------------------- #


@router.get("/api/sampling/intervals", summary="列出采样区间（原报+更正按区间归并）")
def list_intervals(
    elevator: str | None = Query(None, alias="电梯编号"),
    interval_key: str | None = Query(None),
) -> dict[str, Any]:
    with sampling_db() as conn:
        items = list_interval_groups(conn, elevator=elevator, interval_key=interval_key)
        return {"ok": True, "items": items, "total": len(items),
                "note": "每个区间含原报与全部更正版本；计数以区间为一份，重送更正不新增区间"}


@router.get("/api/sampling/intervals/{report_id}", summary="查看单个区间报告版本")
def get_interval_report(report_id: int) -> dict[str, Any]:
    with sampling_db() as conn:
        row = conn.execute("SELECT * FROM sample_reports WHERE id=?", (report_id,)).fetchone()
        if row is None:
            raise HTTPException(404, detail=f"区间报告 {report_id} 不存在")
        view = report_to_view(row)
        group = next((g for g in list_interval_groups(conn) if g["interval_key"] == view["interval_key"]), None)
        return {"ok": True, "report": view, "interval": group}


@router.get("/api/sampling/adjudications", summary="列出全部核定记录")
def list_adjudications(case_no: str | None = Query(None)) -> dict[str, Any]:
    with sampling_db() as conn:
        if case_no:
            rows = conn.execute("SELECT * FROM adjudications WHERE case_no=? ORDER BY id", (case_no,)).fetchall()
        else:
            rows = conn.execute("SELECT * FROM adjudications ORDER BY id DESC LIMIT 200").fetchall()
        items = []
        for r in rows:
            d = row_dict(r)
            d["issues"] = jload(d.get("issues"), [])
            d["snapshot"] = jload(d.get("snapshot"), {})
            items.append(d)
        return {"ok": True, "items": items, "total": len(items)}


@router.get("/api/sampling/cases", summary="列出异常核定单")
def list_cases(elevator: str | None = Query(None), status: str | None = Query(None)) -> dict[str, Any]:
    with sampling_db() as conn:
        sql = "SELECT * FROM cases WHERE 1=1"
        params: list[Any] = []
        if elevator:
            sql += " AND elevator_code=?"
            params.append(elevator)
        if status:
            sql += " AND status=?"
            params.append(status)
        sql += " ORDER BY id DESC LIMIT 200"
        rows = conn.execute(sql, params).fetchall()
        items = []
        for r in rows:
            d = row_dict(r)
            spot = conn.execute("SELECT acceptance_no,basis_no,status FROM spot_checks WHERE case_no=?",
                                (d["case_no"],)).fetchone()
            field = conn.execute("SELECT order_no,status,field_qualification,crew FROM field_orders WHERE case_no=?",
                                 (d["case_no"],)).fetchone()
            rec = conn.execute("SELECT task_no,status,assignee FROM records_tasks WHERE case_no=?",
                               (d["case_no"],)).fetchone()
            d["受理号"] = spot["acceptance_no"] if spot else None
            d["抽检依据编号"] = spot["basis_no"] if spot else None
            d["现场工单号"] = field["order_no"] if field else None
            d["现场状态"] = field["status"] if field else None
            d["资料任务号"] = rec["task_no"] if rec else None
            d["资料状态"] = rec["status"] if rec else None
            items.append(d)
        return {"ok": True, "items": items, "total": len(items)}


@router.get("/api/sampling/cases/{case_no}", summary="重新打开异常核定单：原数据/依据/更正结论/流转全貌")
def get_case(case_no: str) -> dict[str, Any]:
    with sampling_db() as conn:
        return case_view(conn, case_no)


@router.get("/api/sampling/field-orders", summary="列出现场核对工单")
def list_field_orders(status: str | None = Query(None)) -> dict[str, Any]:
    with sampling_db() as conn:
        sql = "SELECT * FROM field_orders WHERE 1=1"
        params: list[Any] = []
        if status:
            sql += " AND status=?"
            params.append(status)
        sql += " ORDER BY id DESC LIMIT 200"
        rows = conn.execute(sql, params).fetchall()
        items = []
        for r in rows:
            d = row_dict(r)
            d["retired_tokens"] = jload(d.get("retired_tokens"), [])
            d["materials"] = jload(d.get("materials"), [])
            d.pop("claim_token", None)
            items.append(d)
        return {"ok": True, "items": items, "total": len(items)}


@router.get("/api/sampling/records-tasks", summary="列出资料核验任务")
def list_records_tasks(status: str | None = Query(None)) -> dict[str, Any]:
    with sampling_db() as conn:
        sql = "SELECT * FROM records_tasks WHERE 1=1"
        params: list[Any] = []
        if status:
            sql += " AND status=?"
            params.append(status)
        sql += " ORDER BY id DESC LIMIT 200"
        rows = conn.execute(sql, params).fetchall()
        items = []
        for r in rows:
            d = row_dict(r)
            d["materials"] = jload(d.get("materials"), [])
            d.pop("claim_token", None)
            items.append(d)
        return {"ok": True, "items": items, "total": len(items)}


@router.get("/api/sampling/materials", summary="列出核对材料包与回执记录")
def list_materials() -> dict[str, Any]:
    with sampling_db() as conn:
        case_rows = conn.execute("SELECT case_no FROM cases ORDER BY id").fetchall()
        packages = [case_view(conn, r["case_no"])["materials"] | {"case_no": r["case_no"]}
                    for r in case_rows]
        return {"ok": True, "items": packages, "total": len(packages)}


@router.get("/api/sampling/elevators/{elevator_code}/summary",
            summary="按电梯汇总各采样时段有效数据（前段故障不被本段改报抹掉）")
def elevator_summary(elevator_code: str) -> dict[str, Any]:
    with sampling_db() as conn:
        groups = list_interval_groups(conn, elevator=elevator_code)
        runs = sum((g["effective"] or {}).get("runs") or 0 for g in groups)
        faults = sum((g["effective"] or {}).get("faults") or 0 for g in groups)
        return {
            "ok": True,
            "elevator_code": elevator_code,
            "电梯编号": elevator_code,
            "intervals": groups,
            "各时段": groups,
            "effective_totals": {"runs": runs, "faults": faults,
                                 "fault_rate_percent": round(faults / runs * 100, 4) if runs else None},
            "说明": "同一时段更正只替换该区间最新有效版本；其他时段（含前段）的故障始终保留",
        }


@router.get("/api/sampling/overview", summary="采样核定口径计数（区间一份、更正去重）")
def overview() -> dict[str, Any]:
    with sampling_db() as conn:
        interval_keys = conn.execute("SELECT COUNT(DISTINCT interval_key) c FROM sample_reports").fetchone()["c"]
        report_count = conn.execute("SELECT COUNT(*) c FROM sample_reports").fetchone()["c"]
        original_count = conn.execute("SELECT COUNT(*) c FROM sample_reports WHERE kind='原报'").fetchone()["c"]
        correction_count = conn.execute("SELECT COUNT(*) c FROM sample_reports WHERE kind='更正'").fetchone()["c"]
        replay_count = conn.execute(
            "SELECT COUNT(*) c FROM timeline WHERE kind='更正重送(幂等)'"
        ).fetchone()["c"]
        adj_count = conn.execute("SELECT COUNT(*) c FROM adjudications").fetchone()["c"]
        eligible_count = conn.execute("SELECT COUNT(*) c FROM adjudications WHERE eligible=1").fetchone()["c"]
        unresolved_count = conn.execute(
            "SELECT COUNT(*) c FROM adjudications WHERE verdict='未核定'"
        ).fetchone()["c"]
        case_count = conn.execute("SELECT COUNT(*) c FROM cases").fetchone()["c"]
        spot_count = conn.execute("SELECT COUNT(*) c FROM spot_checks").fetchone()["c"]
        field_breakdown = {
            r["status"]: r["c"] for r in conn.execute(
                "SELECT status, COUNT(*) c FROM field_orders GROUP BY status")
        }
        records_breakdown = {
            r["status"]: r["c"] for r in conn.execute(
                "SELECT status, COUNT(*) c FROM records_tasks GROUP BY status")
        }
        return {
            "ok": True,
            "interval_count": interval_keys,
            "采样区间数(原报+更正算一份)": interval_keys,
            "report_revision_count": report_count,
            "original_report_count": original_count,
            "correction_version_count": correction_count,
            "correction_replay_count": replay_count,
            "adjudication_count": adj_count,
            "eligible_adjudication_count": eligible_count,
            "unresolved_count": unresolved_count,
            "case_count": case_count,
            "spot_check_count": spot_count,
            "field_order_status": field_breakdown,
            "records_task_status": records_breakdown,
        }


# --------------------------------------------------------------------------- #
# 现场班组：凭异常核定单原号领取 / 受限回执出队
# --------------------------------------------------------------------------- #


@router.post("/api/sampling/field-orders/claim", summary="班组凭异常核定单原号领取现场工作")
@router.post("/api/sampling/field-claim", include_in_schema=False)
@router.post("/api/sampling/field/claim", include_in_schema=False)
def claim_field(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
    """按核定单原号领取。

    - 现场资格有效且工单待领取：发放带令牌的现场核对工作包（含待核原报线索、
      原抽检依据与更正后区间结论）。
    - 已撤回现场资格并转资料岗：返回转岗结果与资料任务，不再发放现场令牌。
    """
    ref = gv(payload, "核定单号", "异常核定单号", "case_no", "case_number", "回执号", "受理号",
             "acceptance_no", "order_no", "现场工单号")
    if ref is None:
        raise HTTPException(400, detail="请提供「核定单号」（异常核定单原号）用于领取")
    crew = as_text(gv(payload, "班组", "领取班组", "维保班组", "crew", "worker", "worker_name")) or "现场班组"
    claimer = as_text(gv(payload, "领取人", "领用人", "claimer", "worker_id", "operator")) or crew
    with sampling_db() as conn:
        case_row = get_case_by_any_ref(conn, str(ref))
        if case_row is None:
            raise HTTPException(404, detail=f"未找到编号为 {ref} 的异常核定单/受理回执")
        case_no = case_row["case_no"]
        field_row = conn.execute("SELECT * FROM field_orders WHERE case_no=?", (case_no,)).fetchone()
        if field_row is None:
            raise HTTPException(409, detail="该核定单尚未签发抽检依据与现场工单，请先完成抽检提交")
        field = row_dict(field_row)
        view = case_view(conn, case_no)

        if field["status"] == "已转资料核验" or field["field_qualification"] == "已撤回":
            rec_row = conn.execute("SELECT * FROM records_tasks WHERE case_no=?", (case_no,)).fetchone()
            rec = row_dict(rec_row) if rec_row else None
            add_timeline(conn, "case", case_no, "班组凭原号领取（获知转资料核验）", claimer,
                         {"crew": crew})
            return {
                "ok": True,
                "claim_outcome": "records_verification",
                "领取结果": "现场资格已撤回，工作交给资料岗继续核验",
                "case_no": case_no, "核定单号": case_no,
                "order_no": field["order_no"], "现场工单号": field["order_no"],
                "field_order_status": field["status"],
                "field_qualification": field["field_qualification"],
                "records_task": (None if not rec else {
                    "task_no": rec["task_no"], "资料任务号": rec["task_no"],
                    "status": rec["status"], "岗位": rec["post"], "assignee": rec["assignee"],
                }),
                "continues_by": view["current_owner"],
                "这项工作由谁继续": view["current_owner"],
                "case_detail": view,
                "message": "该异常核定单的现场领取资格已撤回，原报线索转资料岗继续核验；"
                           "旧现场领取令牌不能再出队",
            }

        if field["status"] == "现场核对中":
            if (field.get("lease_until") or 0) > now_ts():
                raise HTTPException(409, detail=f"现场工单 {field['order_no']} 已由 {field.get('crew') or '其他班组'} 领取，"
                                                "请使用原领取令牌回执，或等待租约失效后重新领取")
            # 租约过期：允许重新领取并换发令牌（旧令牌进入退役列表）。
            retired = jload(field.get("retired_tokens"), [])
            if field.get("claim_token"):
                retired.append(field["claim_token"])
            token = uuid4().hex
            lease_until = now_ts() + FIELD_LEASE_SECONDS
            conn.execute(
                "UPDATE field_orders SET crew=?,claimer=?,claim_token=?,lease_until=?,"
                "status='现场核对中',retired_tokens=? WHERE id=?",
                (crew, claimer, token, lease_until, jdump(retired), field["id"]),
            )
            add_timeline(conn, "case", case_no, "现场班组重新领取（租约失效）", claimer, {"crew": crew})
        elif field["status"] == "现场核对完成":
            raise HTTPException(409, detail=f"现场工单 {field['order_no']} 已核对完成，无需领取")
        else:
            token = uuid4().hex
            lease_until = now_ts() + FIELD_LEASE_SECONDS
            conn.execute(
                "UPDATE field_orders SET crew=?,claimer=?,claim_token=?,lease_until=?,"
                "status='现场核对中',claimed_at=? WHERE id=?",
                (crew, claimer, token, lease_until, now_ts(), field["id"]),
            )
            add_timeline(conn, "case", case_no, "现场班组凭核定单原号领取", claimer,
                         {"crew": crew, "order_no": field["order_no"]})

        view = case_view(conn, case_no)
        root = view["提交抽检时原数据"] or {}
        corrected = view.get("更正后的区间结论")
        work = {
            "title": "采样区间异常原报现场核对",
            "case_no": case_no,
            "order_no": field["order_no"],
            "elevator_code": case_row["elevator_code"],
            "original_report": {
                "报告编号": root.get("report_no"),
                "区间编号": root.get("区间编号"),
                "运行次数": root.get("运行次数"),
                "故障次数": root.get("故障次数"),
                "故障率百分比": root.get("fault_rate_percent"),
                "现场线索": root.get("clue"),
                "线索状态": "待核（原报现场线索仍需核查）",
                "待核": True,
            },
            "original_basis": view.get("抽检依据"),
            "原抽检依据": view.get("抽检依据"),
            "corrected_conclusion": corrected,
            "更正后的区间结论": corrected,
            "field_rules": {
                "allowed_results": FIELD_ALLOWED_RESULTS,
                "forbidden_results": FIELD_FORBIDDEN_MARKERS,
                "note": "留在现场核对的工单只能登记核对情况，不能填报「已查证故障」",
            },
        }
        patch_supervision_link(case_no, 工作流转={"当前阶段": "现场核对中", "继续办理方": f"现场班组：{crew}",
                                                   "现场工单号": field["order_no"]})
        return {
            "ok": True,
            "claim_outcome": "field_work",
            "领取结果": "已领取有待核原报的现场工作",
            "case_no": case_no, "核定单号": case_no,
            "order_no": field["order_no"], "现场工单号": field["order_no"],
            "token": token,
            "lease_until": lease_until,
            "lease_until_readable": now_text(lease_until),
            "work_kind": "field_verification",
            "work": work,
            "allowed_results": FIELD_ALLOWED_RESULTS,
            "forbidden_results": FIELD_FORBIDDEN_MARKERS,
            "case_detail": view,
            "message": "已领取现场核对工作：原报线索待核；请按允许结果回执，不得直接填报已查证故障",
        }


def _is_confirmed_fault_result(result: str) -> bool:
    text = (result or "").strip()
    return any(marker in text for marker in FIELD_FORBIDDEN_MARKERS)


@router.post("/api/sampling/field-orders/{order_no}/complete",
             summary="现场班组提交核对回执（禁止填报已查证故障）")
@router.post("/api/sampling/field-orders/{order_no}/ack", include_in_schema=False)
def complete_field_order(order_no: str, payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
    token = as_text(gv(payload, "token", "领取令牌", "claim_token"))
    result = as_text(gv(payload, "result", "核对结果", "回执结果", "结论"))
    summary = as_text(gv(payload, "summary", "详情摘要", "核对说明", "备注"))
    materials = gv(payload, "materials", "核对材料", "材料清单") or []
    if isinstance(materials, str):
        materials = [m.strip() for m in materials.split("；") if m.strip()]
    if not token:
        raise HTTPException(400, detail="缺少领取令牌 token")
    if not result:
        raise HTTPException(400, detail="缺少核对结果 result")
    if as_bool(gv(payload, "confirmed_fault", "已查证故障"), False) or _is_confirmed_fault_result(result):
        raise HTTPException(
            409,
            detail="现场核对工单不能由班组填报「已查证故障」：原报线索尚待按异常核定流程核验，"
                   "请登记现场核对情况（如“现场核对完成”“线索待资料核验”），故障认定须转资料/监察核验",
        )
    with sampling_db() as conn:
        order_row = conn.execute("SELECT * FROM field_orders WHERE order_no=?", (order_no,)).fetchone()
        if order_row is None:
            raise HTTPException(404, detail=f"现场工单 {order_no} 不存在")
        order = row_dict(order_row)
        retired = jload(order["retired_tokens"], [])
        if order["status"] == "已转资料核验" or order["field_qualification"] == "已撤回":
            raise HTTPException(
                409,
                detail="工单已撤回现场资格并转资料核验，旧领取不能再出队；请由资料岗在资料核验任务中办理",
            )
        if order["claim_token"] != token or token in retired:
            raise HTTPException(409, detail="领取令牌无效或该领取已失效（可能已转资料核验/租约失效），不能出队")
        if order["status"] != "现场核对中":
            raise HTTPException(409, detail=f"工单当前状态为「{order['status']}」，不能提交核对回执")
        if (order.get("lease_until") or 0) <= now_ts():
            raise HTTPException(409, detail="现场领取租约已过期，请凭核定单原号重新领取后再回执")

        ts = now_ts()
        existing_materials = jload(order["materials"], [])
        merged = existing_materials + (materials if isinstance(materials, list) else [])
        conn.execute(
            "UPDATE field_orders SET status='现场核对完成',result=?,summary=?,materials=?,"
            "completed_at=?,claim_token=NULL WHERE id=?",
            (result, summary, jdump(merged), ts, order["id"]),
        )
        add_timeline(conn, "case", order["case_no"], "现场班组提交核对回执",
                     order["claimer"] or order["crew"] or "现场班组",
                     {"order_no": order_no, "result": result, "summary": summary, "materials": materials})
        for item in (materials if isinstance(materials, list) else []):
            add_timeline(conn, "case", order["case_no"], "登记核对材料",
                         order["claimer"] or order["crew"] or "现场班组",
                         {"items": [item] if not isinstance(item, dict) else [item]})
        patch_supervision_link(order["case_no"], 工作流转={
            "当前阶段": "现场核对完成", "继续办理方": f"现场班组：{order['crew'] or ''}",
            "现场工单号": order_no, "现场核对结果": result})
        view = case_view(conn, order["case_no"])
        return {"ok": True, "order_no": order_no, "status": "现场核对完成", "result": result,
                "case_no": order["case_no"], "case_detail": view,
                "message": "现场核对回执已登记；故障是否成立由资料/监察核验流程认定"}


# --------------------------------------------------------------------------- #
# 撤回现场资格 → 资料岗核验
# --------------------------------------------------------------------------- #


@router.post("/api/sampling/cases/{case_no}/transfer-to-records",
             summary="监察员撤回现场资格并将工作交资料岗继续核验")
@router.post("/api/sampling/cases/{case_no}/withdraw-field", include_in_schema=False)
def transfer_to_records(case_no: str, payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    inspector = as_text(gv(payload, "监察员", "操作人", "inspector", "actor")) or "监察员"
    reason = as_text(gv(payload, "原因", "撤回原因", "transfer_reason", "reason", "备注")) or \
        "更正后区间故障率已低于送检阈值，撤回现场抽检资格，原报线索转资料岗核验"
    with sampling_db() as conn:
        case_row = get_case_by_any_ref(conn, case_no)
        if case_row is None:
            raise HTTPException(404, detail=f"异常核定单 {case_no} 不存在")
        case_no = case_row["case_no"]
        field_row = conn.execute("SELECT * FROM field_orders WHERE case_no=?", (case_no,)).fetchone()
        if field_row is None:
            raise HTTPException(409, detail="该核定单没有现场工单，无需转资料核验")

        rec_row = conn.execute("SELECT * FROM records_tasks WHERE case_no=?", (case_no,)).fetchone()
        already = field_row["status"] == "已转资料核验" or field_row["field_qualification"] == "已撤回"
        ts = now_ts()
        if not already:
            retired = jload(field_row["retired_tokens"], [])
            if field_row["claim_token"]:
                retired.append(field_row["claim_token"])
            conn.execute(
                "UPDATE field_orders SET status='已转资料核验',field_qualification='已撤回',"
                "claim_token=NULL,retired_tokens=?,transfer_reason=?,transferred_at=? WHERE id=?",
                (jdump(retired), reason, ts, field_row["id"]),
            )
            if rec_row is None:
                task_no = gen_no("ZL")
                conn.execute(
                    "INSERT INTO records_tasks(task_no,case_no,status,post,materials,created_at,created_text) "
                    "VALUES (?,?, '待领取','资料岗','[]',?,?)",
                    (task_no, case_no, ts, now_text(ts)),
                )
            add_timeline(conn, "case", case_no, "撤回现场资格并转资料岗", inspector,
                         {"reason": reason, "old_claim_retired": bool(field_row["claim_token"])})
            patch_supervision_link(case_no, 工作流转={
                "当前阶段": "已转资料核验", "继续办理方": "资料岗（待领取）",
                "现场工单号": field_row["order_no"], "撤回原因": reason})
        else:
            add_timeline(conn, "case", case_no, "转资料核验(重复操作幂等)", inspector, {"reason": reason})

        view = case_view(conn, case_no)
        rec = (conn.execute("SELECT * FROM records_tasks WHERE case_no=?", (case_no,)).fetchone())
        return {
            "ok": True,
            "replayed": already,
            "case_no": case_no,
            "field_order": {"order_no": field_row["order_no"], "status": "已转资料核验",
                            "field_qualification": "已撤回"},
            "records_task": (None if rec is None else {
                "task_no": rec["task_no"], "资料任务号": rec["task_no"],
                "status": rec["status"], "post": rec["post"]}),
            "continues_by": view["current_owner"],
            "这项工作由谁继续": view["current_owner"],
            "case_detail": view,
            "message": "现场资格已撤回，旧领取令牌已失效；工作交资料岗继续核验，同一次改报未产生第二张现场单",
        }


@router.post("/api/sampling/records/claim", summary="资料岗领取核验任务")
@router.post("/api/sampling/records-task/claim", include_in_schema=False)
def claim_records(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
    ref = gv(payload, "核定单号", "异常核定单号", "case_no", "资料任务号", "task_no", "records_task_no")
    if ref is None:
        raise HTTPException(400, detail="请提供核定单号或资料核验任务号")
    assignee = as_text(gv(payload, "资料岗人员", "领取人", "assignee", "claimer", "worker")) or "资料岗"
    post = as_text(gv(payload, "岗位", "post")) or "资料岗"
    with sampling_db() as conn:
        rec_row = conn.execute(
            "SELECT * FROM records_tasks WHERE task_no=? OR case_no=?", (str(ref), str(ref))
        ).fetchone()
        if rec_row is None:
            case_row = get_case_by_any_ref(conn, str(ref))
            if case_row is None:
                raise HTTPException(404, detail=f"未找到资料核验任务：{ref}")
            rec_row = conn.execute("SELECT * FROM records_tasks WHERE case_no=?",
                                   (case_row["case_no"],)).fetchone()
            if rec_row is None:
                raise HTTPException(409, detail="该核定单尚未转入资料核验")
        if rec_row["status"] == "核验完成":
            raise HTTPException(409, detail=f"资料任务 {rec_row['task_no']} 已核验完成")
        if rec_row["status"] == "资料核验中" and (rec_row["lease_until"] or 0) > now_ts():
            raise HTTPException(409, detail=f"资料任务 {rec_row['task_no']} 已由 {rec_row['assignee'] or '资料岗'} 领取")
        token = uuid4().hex
        lease_until = now_ts() + RECORDS_LEASE_SECONDS
        conn.execute(
            "UPDATE records_tasks SET status='资料核验中',post=?,assignee=?,claimer=?,"
            "claim_token=?,lease_until=?,claimed_at=? WHERE id=?",
            (post, assignee, assignee, token, lease_until, now_ts(), rec_row["id"]),
        )
        add_timeline(conn, "case", rec_row["case_no"], "资料岗领取核验", assignee,
                     {"task_no": rec_row["task_no"]})
        view = case_view(conn, rec_row["case_no"])
        patch_supervision_link(rec_row["case_no"], 工作流转={
            "当前阶段": "资料核验中", "继续办理方": f"资料岗：{assignee}",
            "资料任务号": rec_row["task_no"]})
        return {"ok": True, "claim_outcome": "records_work",
                "task_no": rec_row["task_no"], "资料任务号": rec_row["task_no"],
                "case_no": rec_row["case_no"], "token": token,
                "lease_until_readable": now_text(lease_until),
                "work": {"original_basis": view.get("抽检依据"),
                         "原抽检依据": view.get("抽检依据"),
                         "corrected_conclusion": view.get("更正后的区间结论"),
                         "更正后的区间结论": view.get("更正后的区间结论"),
                         "original_report": view.get("提交抽检时原数据")},
                "continues_by": f"资料岗：{assignee}",
                "case_detail": view,
                "message": "资料核验任务已领取"}


@router.post("/api/sampling/records-tasks/{task_no}/complete",
             summary="资料岗提交核验结论")
def complete_records_task(task_no: str, payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
    token = as_text(gv(payload, "token", "领取令牌", "claim_token"))
    conclusion = as_text(gv(payload, "核验结论", "conclusion", "result"))
    summary = as_text(gv(payload, "summary", "详情摘要", "核验说明"))
    if not token:
        raise HTTPException(400, detail="缺少领取令牌 token")
    if not conclusion:
        raise HTTPException(400, detail="缺少核验结论 conclusion")
    with sampling_db() as conn:
        rec = conn.execute("SELECT * FROM records_tasks WHERE task_no=?", (task_no,)).fetchone()
        if rec is None:
            raise HTTPException(404, detail=f"资料任务 {task_no} 不存在")
        if rec["claim_token"] != token or rec["status"] != "资料核验中":
            raise HTTPException(409, detail="资料领取令牌无效或任务状态已变化，不能提交")
        conn.execute(
            "UPDATE records_tasks SET status='核验完成',conclusion=?,summary=?,completed_at=?,"
            "claim_token=NULL WHERE id=?",
            (conclusion, summary, now_ts(), rec["id"]),
        )
        add_timeline(conn, "case", rec["case_no"], "资料岗提交核验结论",
                     rec["assignee"] or "资料岗", {"task_no": task_no, "conclusion": conclusion, "summary": summary})
        patch_supervision_link(rec["case_no"], 工作流转={
            "当前阶段": "资料核验完成", "继续办理方": f"资料岗：{rec['assignee'] or ''}",
            "资料任务号": task_no, "资料核验结论": conclusion})
        view = case_view(conn, rec["case_no"])
        return {"ok": True, "task_no": task_no, "status": "核验完成", "conclusion": conclusion,
                "case_no": rec["case_no"], "case_detail": view,
                "message": "资料核验结论已登记，监察员可凭原回执领取/交回核对材料"}


@router.post("/api/sampling/records/complete", include_in_schema=False)
def complete_records_by_body(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
    task_no = as_text(gv(payload, "task_no", "资料任务号"))
    if not task_no:
        raise HTTPException(400, detail="缺少 task_no / 资料任务号")
    return complete_records_task(task_no, payload)


# --------------------------------------------------------------------------- #
# 监察员凭原回执领取 / 交回核对材料
# --------------------------------------------------------------------------- #


def _check_receipt(conn: sqlite3.Connection, case_no: str, receipt_no: str) -> dict[str, Any]:
    case_row = get_case_by_any_ref(conn, case_no)
    if case_row is None:
        raise HTTPException(404, detail=f"异常核定单 {case_no} 不存在")
    spot = conn.execute("SELECT * FROM spot_checks WHERE case_no=?", (case_row["case_no"],)).fetchone()
    valid_refs = {case_row["case_no"]}
    if spot:
        valid_refs.update({spot["acceptance_no"], spot["basis_no"]})
    if receipt_no not in valid_refs:
        raise HTTPException(409, detail="回执号与原受理回执（受理号/抽检依据编号/核定单原号）不符")
    return case_row


@router.post("/api/sampling/cases/{case_no}/materials",
             summary="登记核对材料（现场班组/资料岗提交）")
def add_case_materials(case_no: str, payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
    items = gv(payload, "材料清单", "核对材料", "materials", "items") or []
    if isinstance(items, str):
        items = [s.strip() for s in re.split(r"[；;,\n]", items) if s.strip()]
    if isinstance(items, dict):
        items = [items]
    actor = as_text(gv(payload, "提交人", "登记人", "actor", "operator")) or "核对人员"
    with sampling_db() as conn:
        case_row = _check_receipt(conn, case_no, as_text(gv(payload, "回执号", "receipt_no")) or "") \
            if gv(payload, "回执号", "receipt_no") else get_case_by_any_ref(conn, case_no)
        if case_row is None:
            raise HTTPException(404, detail=f"异常核定单 {case_no} 不存在")
        for item in items:
            add_timeline(conn, "case", case_row["case_no"], "登记核对材料", actor, {"items": [item]})
        view = case_view(conn, case_row["case_no"])
        return {"ok": True, "case_no": case_row["case_no"], "materials": view["核对材料"],
                "message": f"已登记 {len(items)} 项核对材料"}


@router.post("/api/sampling/cases/{case_no}/materials/receive",
             summary="监察员凭原回执实际领取核对材料")
def receive_materials(case_no: str, payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    receipt_no = as_text(gv(payload, "回执号", "原回执", "受理号", "receipt_no", "acceptance_no"))
    if not receipt_no:
        raise HTTPException(400, detail="请提供原回执号（提交抽检时收到的受理号）")
    inspector = as_text(gv(payload, "监察员", "领取人", "inspector", "operator")) or "监察员"
    note = as_text(gv(payload, "备注", "note"))
    with sampling_db() as conn:
        case_row = _check_receipt(conn, case_no, receipt_no)
        add_timeline(conn, "case", case_row["case_no"], "监察员领取核对材料", inspector,
                     {"receipt_no": receipt_no, "note": note})
        view = case_view(conn, case_row["case_no"])
        return {"ok": True, "action": "领取", "case_no": case_row["case_no"],
                "materials_status": view["核对材料"]["状态"], "holder": inspector,
                "continues_by": view["current_owner"],
                "case_detail": view,
                "message": "监察员已凭原回执领取核对材料"}


@router.post("/api/sampling/cases/{case_no}/materials/return",
             summary="监察员凭原回执交回核对材料")
def return_materials(case_no: str, payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    receipt_no = as_text(gv(payload, "回执号", "原回执", "受理号", "receipt_no", "acceptance_no"))
    if not receipt_no:
        raise HTTPException(400, detail="请提供原回执号（提交抽检时收到的受理号）")
    inspector = as_text(gv(payload, "监察员", "交回人", "inspector", "operator")) or "监察员"
    note = as_text(gv(payload, "备注", "note"))
    with sampling_db() as conn:
        case_row = _check_receipt(conn, case_no, receipt_no)
        add_timeline(conn, "case", case_row["case_no"], "监察员交回核对材料", inspector,
                     {"receipt_no": receipt_no, "note": note})
        view = case_view(conn, case_row["case_no"])
        return {"ok": True, "action": "交回", "case_no": case_row["case_no"],
                "materials_status": view["核对材料"]["状态"], "holder": None,
                "continues_by": view["current_owner"],
                "case_detail": view,
                "message": "核对材料已凭原回执交回并留痕"}


# --------------------------------------------------------------------------- #
# 跨前缀兼容别名：监察/抽检口径在不同入口下可能使用 /api/inspection、
# /api/spotcheck、/api/interval 等前缀；行为与 /api/sampling  canonical 路由一致。
# --------------------------------------------------------------------------- #
_ALIASES: list[tuple[str, Any, list[str]]] = [
    ("/api/sampling/claim", claim_field, ["POST"]),
    ("/api/inspection/adjudicate", adjudicate, ["POST"]),
    ("/api/inspection/verify-interval", adjudicate, ["POST"]),
    ("/api/spotcheck/adjudicate", adjudicate, ["POST"]),
    ("/api/spot-check/interval-adjudicate", adjudicate, ["POST"]),
    ("/api/interval/adjudicate", adjudicate, ["POST"]),
    ("/api/runtime/sampling-adjudicate", adjudicate, ["POST"]),
    ("/api/business/sampling-adjudicate", adjudicate, ["POST"]),
    ("/api/supervise/adjudicate", adjudicate, ["POST"]),
    ("/api/supervise/sampling-adjudicate", adjudicate, ["POST"]),
    ("/api/supervise/corrections", submit_correction, ["POST"]),
    ("/api/inspection/corrections", submit_correction, ["POST"]),
    ("/api/inspection/field-claim", claim_field, ["POST"]),
    ("/api/supervise/field-claim", claim_field, ["POST"]),
    ("/api/inspection/field-orders/{order_no}/complete", complete_field_order, ["POST"]),
    ("/api/inspection/cases/{case_no}/transfer-to-records", transfer_to_records, ["POST"]),
    ("/api/inspection/records/claim", claim_records, ["POST"]),
    ("/api/inspection/cases/{case_no}/materials/receive", receive_materials, ["POST"]),
    ("/api/inspection/cases/{case_no}/materials/return", return_materials, ["POST"]),
    ("/api/inspection/cases/{case_no}", get_case, ["GET"]),
]
for _alias_path, _alias_handler, _alias_methods in _ALIASES:
    router.add_api_route(
        _alias_path, _alias_handler, methods=_alias_methods, include_in_schema=False
    )
