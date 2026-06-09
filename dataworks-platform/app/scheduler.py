"""DAG 拓扑排序与（模拟）任务执行引擎。

execute_node 当前为模拟执行：写入实例状态与日志，不真正连接计算引擎。
接入真实引擎（MaxCompute / Spark / DataX 等）时只需替换该函数实现。
"""
import random
import time
from datetime import datetime

from .database import get_conn

_NOW = lambda: datetime.now().strftime("%Y-%m-%d %H:%M:%S")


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


def run_workflow(workflow_id: int, trigger: str = "manual") -> list[dict]:
    """按 DAG 拓扑序运行工作流，上游失败则下游全部跳过。返回实例摘要。"""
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
    return results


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
