"""DAG 拓扑排序与（模拟）任务执行引擎。

execute_node 当前为模拟执行：写入实例状态与日志，不真正连接计算引擎。
接入真实引擎（MaxCompute / Spark / DataX 等）时只需替换该函数实现。
"""
import random
import threading
import time
from datetime import datetime

from .database import get_conn

_NOW = lambda: datetime.now().strftime("%Y-%m-%d %H:%M:%S")


# ---------- cron ----------

def _field_match(field: str, value: int) -> bool:
    """支持 * 、数字、a,b,c 、*/n 四种写法。"""
    for part in field.split(","):
        if part == "*":
            return True
        if part.startswith("*/"):
            if value % int(part[2:]) == 0:
                return True
        elif part.isdigit() and int(part) == value:
            return True
    return False


def cron_match(expr: str, now: datetime) -> bool:
    """五段 cron（分 时 日 月 周），周日=0。格式非法时视为不匹配。"""
    parts = expr.split()
    if len(parts) != 5:
        return False
    minute, hour, day, month, weekday = parts
    try:
        return (_field_match(minute, now.minute) and _field_match(hour, now.hour)
                and _field_match(day, now.day) and _field_match(month, now.month)
                and _field_match(weekday, now.isoweekday() % 7))
    except ValueError:
        return False


def topo_sort(nodes: list[dict], deps: list[tuple[int, int]]) -> list[dict]:
    """按依赖（node_id, upstream_id）返回拓扑序，存在环则抛错。"""
    indeg = {n["id"]: 0 for n in nodes}
    downstream: dict[int, list[int]] = {n["id"]: [] for n in nodes}
    for node_id, upstream_id in deps:
        indeg[node_id] += 1
        downstream[upstream_id].append(node_id)

    queue = sorted(nid for nid, d in indeg.items() if d == 0)
    by_id = {n["id"]: n for n in nodes}
    ordered: list[dict] = []
    while queue:
        nid = queue.pop(0)
        ordered.append(by_id[nid])
        for child in downstream[nid]:
            indeg[child] -= 1
            if indeg[child] == 0:
                queue.append(child)
    if len(ordered) != len(nodes):
        raise ValueError("工作流依赖存在环，无法调度")
    return ordered


def execute_node(node: dict, instance_id: int) -> bool:
    """模拟执行单个节点，返回是否成功。"""
    started = _NOW()
    with get_conn() as conn:
        conn.execute(
            "UPDATE instances SET status='running', started_at=? WHERE id=?",
            (started, instance_id),
        )
    time.sleep(random.uniform(0.05, 0.2))  # 模拟运行耗时
    success = random.random() > 0.05       # 5% 概率随机失败，便于演示运维链路
    log_lines = [
        f"[{started}] INFO 节点 {node['name']} ({node['node_type']}) 开始执行",
        f"[{started}] INFO 提交内容: {(node.get('content') or '').strip()[:120] or '<空>'}",
    ]
    if success:
        log_lines.append(f"[{_NOW()}] INFO 执行成功，影响行数 {random.randint(100, 99999)}")
    else:
        log_lines.append(f"[{_NOW()}] ERROR 执行失败: 模拟引擎异常 (exit code 1)")
    with get_conn() as conn:
        conn.execute(
            "UPDATE instances SET status=?, finished_at=?, log=? WHERE id=?",
            ("success" if success else "failed", _NOW(), "\n".join(log_lines), instance_id),
        )
    return success


def rerun_instance(instance_id: int) -> dict:
    """重跑一个实例对应的节点，生成新实例。"""
    with get_conn() as conn:
        inst = conn.execute("SELECT * FROM instances WHERE id=?", (instance_id,)).fetchone()
        if not inst:
            raise ValueError("实例不存在")
        node = conn.execute("SELECT * FROM nodes WHERE id=?", (inst["node_id"],)).fetchone() \
            if inst["node_id"] else None
        if not node:
            raise ValueError("该实例没有关联节点，无法重跑")
        cur = conn.execute(
            "INSERT INTO instances(node_id, node_name, workflow_id, trigger_, status) "
            "VALUES (?,?,?,'rerun','pending')",
            (node["id"], node["name"], node["workflow_id"]),
        )
        new_id = cur.lastrowid
    ok = execute_node(dict(node), new_id)
    return {"instance_id": new_id, "node": node["name"], "status": "success" if ok else "failed"}


def _auto_quality_checks(workflow_id: int) -> list[dict]:
    """工作流成功后，自动校验「表名出现在任一节点内容里」的质量规则。"""
    with get_conn() as conn:
        contents = " ".join(r["content"] or "" for r in conn.execute(
            "SELECT content FROM nodes WHERE workflow_id=?", (workflow_id,)))
        rules = [dict(r) for r in conn.execute("SELECT * FROM quality_rules")]
    return [run_quality_check(r) for r in rules if r["table_name"] in contents]


def run_workflow(workflow_id: int, trigger: str = "manual") -> dict:
    """按 DAG 拓扑序运行工作流，上游失败则下游全部跳过。

    全部节点成功时自动触发关联表的质量规则校验。
    """
    with get_conn() as conn:
        nodes = [dict(r) for r in conn.execute(
            "SELECT * FROM nodes WHERE workflow_id=?", (workflow_id,))]
        deps = [(r["node_id"], r["upstream_id"]) for r in conn.execute(
            "SELECT d.node_id, d.upstream_id FROM node_deps d "
            "JOIN nodes n ON n.id = d.node_id WHERE n.workflow_id=?",
            (workflow_id,))]
    if not nodes:
        raise ValueError("工作流没有任何节点")

    ordered = topo_sort(nodes, deps)
    upstream_of = {n["id"]: [u for (c, u) in deps if c == n["id"]] for n in nodes}
    status: dict[int, str] = {}
    results = []
    for node in ordered:
        with get_conn() as conn:
            cur = conn.execute(
                "INSERT INTO instances(node_id, node_name, workflow_id, trigger_, status) "
                "VALUES (?,?,?,?, 'pending')",
                (node["id"], node["name"], workflow_id, trigger),
            )
            instance_id = cur.lastrowid
        if any(status.get(u) != "success" for u in upstream_of[node["id"]]):
            status[node["id"]] = "failed"
            with get_conn() as conn:
                conn.execute(
                    "UPDATE instances SET status='failed', finished_at=?, "
                    "log='上游节点失败，本节点跳过执行' WHERE id=?",
                    (_NOW(), instance_id),
                )
        else:
            ok = execute_node(node, instance_id)
            status[node["id"]] = "success" if ok else "failed"
        results.append({
            "instance_id": instance_id,
            "node": node["name"],
            "status": status[node["id"]],
        })
    quality = _auto_quality_checks(workflow_id) \
        if all(s == "success" for s in status.values()) else []
    return {"results": results, "quality_checks": quality}


def run_quality_check(rule: dict) -> dict:
    """模拟执行一条质量规则校验，写入校验记录。"""
    if rule["rule_type"] == "not_null":
        bad_ratio = random.uniform(0, 0.03)
        passed = bad_ratio <= rule["threshold"]
        detail = f"空值比例 {bad_ratio:.2%}，阈值 {rule['threshold']:.2%}"
    elif rule["rule_type"] == "unique":
        dup = random.randint(0, 3)
        passed = dup == 0
        detail = f"重复主键 {dup} 条"
    else:  # row_count
        delta = random.uniform(-0.2, 0.2)
        passed = abs(delta) <= (rule["threshold"] or 0.1)
        detail = f"行数较昨日波动 {delta:+.2%}，允许 ±{(rule['threshold'] or 0.1):.0%}"
    with get_conn() as conn:
        conn.execute(
            "INSERT INTO quality_checks(rule_id, passed, detail) VALUES (?,?,?)",
            (rule["id"], int(passed), detail),
        )
    return {"rule": rule["name"], "passed": passed, "detail": detail}


# ---------- 后台定时调度 ----------

_scheduler_started = False


def _scheduler_loop() -> None:
    fired: set[tuple[int, str]] = set()  # (workflow_id, 分钟) 去重，避免同一分钟重复触发
    while True:
        now = datetime.now()
        minute_key = now.strftime("%Y-%m-%d %H:%M")
        try:
            with get_conn() as conn:
                workflows = [dict(r) for r in conn.execute(
                    "SELECT id, schedule FROM workflows WHERE status='online'")]
            for wf in workflows:
                key = (wf["id"], minute_key)
                if key not in fired and cron_match(wf["schedule"], now):
                    fired.add(key)
                    run_workflow(wf["id"], trigger="schedule")
        except Exception:
            pass  # 调度循环不能因单次异常退出
        if len(fired) > 10000:
            fired = {k for k in fired if k[1] == minute_key}
        time.sleep(20)


def start_scheduler() -> None:
    global _scheduler_started
    if _scheduler_started:
        return
    _scheduler_started = True
    threading.Thread(target=_scheduler_loop, name="cron-scheduler", daemon=True).start()
