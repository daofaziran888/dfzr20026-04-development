# 电梯安全监察调度服务

接收电梯档案、维保计划与故障处置请求，分配可过期的安全监察租约并核对回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 按采样区间核定异常与抽检流转

监测记录可算故障率；采样核定子域（`app/sampling.py`，数据在 `SAMPLING_DB`，默认 `backend/runtime/sampling.sqlite3`）补齐“按指定采样区间提交异常抽检”的入口。核心规则：

- 区间以 `电梯编号 + 区间编号` 标识同一时段；**原报与同一时段更正只算一份**，更正按版本留存，重送同一更正（更正编号或相同内容）幂等返回、不重复计数。
- 核定先校验有效运行次数/故障次数；缺失、非整数、非正数等逐项列入 `问题项`，结论为 `未核定`，**不会算成正常**。
- 故障率 = 故障次数 / 运行次数 × 100，**严格超过 0.5%** 才具备送检资格（阈值可用 `故障率阈值` 覆盖）。
- 合格核定生成**异常核定单原号**（`HD-…`，即班组领取用的原号）、**抽检依据编号**（`YJ-…`）与**受理号**（`SL-…`），并创建/关联 `supervise` 监察单，冻结提交抽检时的原数据快照与依据；重开监察单 `GET /api/supervise/{id}` 即可回看。
- 更正产生“更正后的区间结论”，但不改写已签发依据与原监察单，也不产生第二张有效现场单；同梯其他时段（如前段 200 次/2 故障）始终保留。
- 班组 `POST /api/sampling/field-orders/claim` 凭核定单原号领取：现场资格有效时返回带令牌的现场工作（含待核原报线索、原依据、更正结论）；已撤回现场资格转资料岗时返回 `claim_outcome=records_verification` 与资料任务。
- 现场回执 `POST /api/sampling/field-orders/{order_no}/complete` 禁止填报 `已查证故障`（HTTP 409，工单保持现场核对中）；`POST /api/sampling/cases/{case_no}/transfer-to-records` 撤回现场资格后旧领取令牌立即退役，旧令牌回执返回 409。
- 资料岗 `POST /api/sampling/records/claim`、`POST /api/sampling/records-tasks/{task_no}/complete` 继续核验；监察员凭原受理号 `POST /api/sampling/cases/{case_no}/materials/receive|return` 领取/交回核对材料。
- 全量案件视图 `GET /api/sampling/cases/{case_no}` 汇总原数据、原抽检依据、更正结论、现场/资料任务、材料回执、继续办理人与时间线；`GET /api/sampling/overview` 按区间一份口径计数。

典型场景（前段 200 次/2 故障，本段随后 100 次/1 故障 = 1%）：

```sh
# 1) 登记两段区间
curl -X POST http://127.0.0.1:8000/api/sampling/intervals -H 'Content-Type: application/json' \
  -d '{"电梯编号":"TJ-DEMO-1","区间编号":"SEG-PREV","运行次数":200,"故障次数":2}'
curl -X POST http://127.0.0.1:8000/api/sampling/intervals -H 'Content-Type: application/json' \
  -d '{"电梯编号":"TJ-DEMO-1","区间编号":"SEG-CUR","运行次数":100,"故障次数":1,"现场线索":"门机异响并停梯一次"}'
# 2) 按区间核定：1% > 0.5%，返回 HD 核定单号 / SL 受理号 / YJ 依据 / 监察单 id
curl -X POST http://127.0.0.1:8000/api/sampling/adjudicate -H 'Content-Type: application/json' \
  -d '{"电梯编号":"TJ-DEMO-1","区间编号":"SEG-CUR","监察员":"监察员陈刚"}'
# 3) 监测端签出更正：本段改为 100 次/0 故障（重送同更正编号幂等）
curl -X POST http://127.0.0.1:8000/api/sampling/corrections -H 'Content-Type: application/json' \
  -d '{"电梯编号":"TJ-DEMO-1","区间编号":"SEG-CUR","运行次数":100,"故障次数":0,"更正编号":"GZ-DEMO-1"}'
# 4) 班组凭 HD 原号领取；用返回 token 回执（报“已查证故障”会被 409 拒绝）
curl -X POST http://127.0.0.1:8000/api/sampling/field-orders/claim -H 'Content-Type: application/json' \
  -d '{"核定单号":"HD-…","班组":"现场班组A","领取人":"小赵"}'
# 5) 监察员重开案件/监察单，查看原数据、原依据与更正结论
curl http://127.0.0.1:8000/api/sampling/cases/HD-…
curl http://127.0.0.1:8000/api/supervise/<监察单id>
```

请求字段同时接受中文别名（`电梯编号/运行次数/故障次数/核定单号/回执号` 等）与英文键（`elevator_code/runs/faults/case_no/receipt_no` 等）；`/api/sample/adjudicate`、`/api/inspection/adjudicate` 等为兼容别名。测试见 `backend/tests/test_sampling.py`（随 `make test` 运行）。

