"""Mini DataWorks 数据平台 — FastAPI 入口与全部 REST 路由。"""
import random
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse

from . import scheduler
from .database import get_conn, init_db, rows_to_dicts
from .models import DatasourceIn, NodeIn, QualityRuleIn, SyncTaskIn, WorkflowIn
from .seed import seed_if_empty

app = FastAPI(title="Mini DataWorks 数据平台", version="1.0.0")
WEB_DIR = Path(__file__).resolve().parent.parent / "web"


@app.on_event("startup")
def startup() -> None:
    init_db()
    seed_if_empty()
    scheduler.start_scheduler()


@app.get("/", include_in_schema=False)
def index():
    return FileResponse(WEB_DIR / "index.html")


# ---------- 工作台 ----------

@app.get("/api/overview")
def overview():
    with get_conn() as conn:
        count = lambda sql: conn.execute(sql).fetchone()[0]
        return {
            "datasources": count("SELECT COUNT(*) FROM datasources"),
            "sync_tasks": count("SELECT COUNT(*) FROM sync_tasks"),
            "workflows": count("SELECT COUNT(*) FROM workflows"),
            "nodes": count("SELECT COUNT(*) FROM nodes"),
            "instances_today": count(
                "SELECT COUNT(*) FROM instances WHERE date(started_at)=date('now','localtime')"),
            "instances_failed": count("SELECT COUNT(*) FROM instances WHERE status='failed'"),
            "quality_rules": count("SELECT COUNT(*) FROM quality_rules"),
            "catalog_tables": count("SELECT COUNT(*) FROM catalog_tables"),
        }


# ---------- 数据源管理 ----------

@app.get("/api/datasources")
def list_datasources():
    with get_conn() as conn:
        return rows_to_dicts(conn.execute("SELECT * FROM datasources ORDER BY id"))


@app.post("/api/datasources", status_code=201)
def create_datasource(body: DatasourceIn):
    with get_conn() as conn:
        try:
            cur = conn.execute(
                "INSERT INTO datasources(name, type, host, port, database_, username, env) "
                "VALUES (?,?,?,?,?,?,?)",
                (body.name, body.type, body.host, body.port, body.database, body.username, body.env),
            )
        except Exception as e:
            raise HTTPException(400, f"创建失败: {e}")
        return {"id": cur.lastrowid}


@app.post("/api/datasources/{ds_id}/test")
def test_datasource(ds_id: int):
    with get_conn() as conn:
        row = conn.execute("SELECT * FROM datasources WHERE id=?", (ds_id,)).fetchone()
        if not row:
            raise HTTPException(404, "数据源不存在")
        ok = random.random() > 0.1  # 模拟连通性测试
        conn.execute("UPDATE datasources SET status=? WHERE id=?", ("ok" if ok else "error", ds_id))
        return {"id": ds_id, "connected": ok}


@app.delete("/api/datasources/{ds_id}", status_code=204)
def delete_datasource(ds_id: int):
    with get_conn() as conn:
        used = conn.execute(
            "SELECT COUNT(*) FROM sync_tasks WHERE source_id=? OR target_id=?", (ds_id, ds_id)
        ).fetchone()[0]
        if used:
            raise HTTPException(400, "该数据源被同步任务引用，无法删除")
        conn.execute("DELETE FROM datasources WHERE id=?", (ds_id,))


# ---------- 数据集成 ----------

@app.get("/api/sync-tasks")
def list_sync_tasks():
    with get_conn() as conn:
        return rows_to_dicts(conn.execute(
            "SELECT t.*, s.name AS source_name, d.name AS target_name "
            "FROM sync_tasks t JOIN datasources s ON s.id=t.source_id "
            "JOIN datasources d ON d.id=t.target_id ORDER BY t.id"))


@app.post("/api/sync-tasks", status_code=201)
def create_sync_task(body: SyncTaskIn):
    with get_conn() as conn:
        for ds_id in (body.source_id, body.target_id):
            if not conn.execute("SELECT 1 FROM datasources WHERE id=?", (ds_id,)).fetchone():
                raise HTTPException(400, f"数据源 {ds_id} 不存在")
        try:
            cur = conn.execute(
                "INSERT INTO sync_tasks(name, source_id, source_table, target_id, target_table, mode) "
                "VALUES (?,?,?,?,?,?)",
                (body.name, body.source_id, body.source_table,
                 body.target_id, body.target_table, body.mode),
            )
        except Exception as e:
            raise HTTPException(400, f"创建失败: {e}")
        return {"id": cur.lastrowid}


@app.post("/api/sync-tasks/{task_id}/run")
def run_sync_task(task_id: int):
    with get_conn() as conn:
        task = conn.execute("SELECT * FROM sync_tasks WHERE id=?", (task_id,)).fetchone()
    if not task:
        raise HTTPException(404, "同步任务不存在")
    node = {"name": task["name"], "node_type": "sync",
            "content": f"{task['source_table']} -> {task['target_table']} ({task['mode']})"}
    with get_conn() as conn:
        cur = conn.execute(
            "INSERT INTO instances(node_name, trigger_, status) VALUES (?, 'manual', 'pending')",
            (task["name"],),
        )
        instance_id = cur.lastrowid
    ok = scheduler.execute_node(node, instance_id)
    return {"instance_id": instance_id, "status": "success" if ok else "failed"}


# ---------- 数据开发 ----------

@app.get("/api/workflows")
def list_workflows():
    with get_conn() as conn:
        workflows = rows_to_dicts(conn.execute("SELECT * FROM workflows ORDER BY id"))
        for wf in workflows:
            nodes = rows_to_dicts(conn.execute(
                "SELECT * FROM nodes WHERE workflow_id=? ORDER BY id", (wf["id"],)))
            name_of = {n["id"]: n["name"] for n in nodes}
            for n in nodes:
                n["upstream"] = [name_of[r["upstream_id"]] for r in conn.execute(
                    "SELECT upstream_id FROM node_deps WHERE node_id=?", (n["id"],))]
            wf["nodes"] = nodes
        return workflows


@app.post("/api/workflows", status_code=201)
def create_workflow(body: WorkflowIn):
    with get_conn() as conn:
        try:
            cur = conn.execute(
                "INSERT INTO workflows(name, owner, schedule, description) VALUES (?,?,?,?)",
                (body.name, body.owner, body.schedule, body.description),
            )
        except Exception as e:
            raise HTTPException(400, f"创建失败: {e}")
        return {"id": cur.lastrowid}


@app.post("/api/workflows/{wf_id}/nodes", status_code=201)
def add_node(wf_id: int, body: NodeIn):
    with get_conn() as conn:
        if not conn.execute("SELECT 1 FROM workflows WHERE id=?", (wf_id,)).fetchone():
            raise HTTPException(404, "工作流不存在")
        try:
            cur = conn.execute(
                "INSERT INTO nodes(workflow_id, name, node_type, content) VALUES (?,?,?,?)",
                (wf_id, body.name, body.node_type, body.content),
            )
        except Exception as e:
            raise HTTPException(400, f"创建失败: {e}")
        node_id = cur.lastrowid
        for up_name in body.upstream_names:
            up = conn.execute(
                "SELECT id FROM nodes WHERE workflow_id=? AND name=?", (wf_id, up_name)
            ).fetchone()
            if not up:
                raise HTTPException(400, f"上游节点不存在: {up_name}")
            conn.execute("INSERT INTO node_deps(node_id, upstream_id) VALUES (?,?)",
                         (node_id, up["id"]))
        return {"id": node_id}


@app.post("/api/workflows/{wf_id}/run")
def run_workflow(wf_id: int):
    with get_conn() as conn:
        if not conn.execute("SELECT 1 FROM workflows WHERE id=?", (wf_id,)).fetchone():
            raise HTTPException(404, "工作流不存在")
    try:
        return scheduler.run_workflow(wf_id)
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.post("/api/workflows/{wf_id}/pause")
def pause_workflow(wf_id: int):
    return _set_workflow_status(wf_id, "paused")


@app.post("/api/workflows/{wf_id}/resume")
def resume_workflow(wf_id: int):
    return _set_workflow_status(wf_id, "online")


def _set_workflow_status(wf_id: int, status: str) -> dict:
    with get_conn() as conn:
        cur = conn.execute("UPDATE workflows SET status=? WHERE id=?", (status, wf_id))
        if cur.rowcount == 0:
            raise HTTPException(404, "工作流不存在")
    return {"id": wf_id, "status": status}


# ---------- 运维中心 ----------

@app.get("/api/instances")
def list_instances(status: str | None = None, limit: int = 50):
    sql = ("SELECT i.id, i.node_name, i.workflow_id, w.name AS workflow_name, "
           "i.trigger_, i.status, i.started_at, i.finished_at "
           "FROM instances i LEFT JOIN workflows w ON w.id=i.workflow_id ")
    args: list = []
    if status:
        sql += "WHERE i.status=? "
        args.append(status)
    sql += "ORDER BY i.id DESC LIMIT ?"
    args.append(min(limit, 500))
    with get_conn() as conn:
        return rows_to_dicts(conn.execute(sql, args))


@app.post("/api/instances/{instance_id}/rerun")
def rerun_instance(instance_id: int):
    try:
        return scheduler.rerun_instance(instance_id)
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.get("/api/instances/{instance_id}/log")
def instance_log(instance_id: int):
    with get_conn() as conn:
        row = conn.execute("SELECT log, status FROM instances WHERE id=?", (instance_id,)).fetchone()
    if not row:
        raise HTTPException(404, "实例不存在")
    return {"id": instance_id, "status": row["status"], "log": row["log"]}


# ---------- 数据质量 ----------

@app.get("/api/quality/rules")
def list_quality_rules():
    with get_conn() as conn:
        return rows_to_dicts(conn.execute(
            "SELECT r.*, "
            "(SELECT passed FROM quality_checks c WHERE c.rule_id=r.id "
            " ORDER BY c.id DESC LIMIT 1) AS last_passed "
            "FROM quality_rules r ORDER BY r.id"))


@app.post("/api/quality/rules", status_code=201)
def create_quality_rule(body: QualityRuleIn):
    with get_conn() as conn:
        try:
            cur = conn.execute(
                "INSERT INTO quality_rules(name, table_name, column_name, rule_type, threshold, severity) "
                "VALUES (?,?,?,?,?,?)",
                (body.name, body.table_name, body.column_name,
                 body.rule_type, body.threshold, body.severity),
            )
        except Exception as e:
            raise HTTPException(400, f"创建失败: {e}")
        return {"id": cur.lastrowid}


@app.post("/api/quality/rules/{rule_id}/check")
def trigger_quality_check(rule_id: int):
    with get_conn() as conn:
        rule = conn.execute("SELECT * FROM quality_rules WHERE id=?", (rule_id,)).fetchone()
    if not rule:
        raise HTTPException(404, "质量规则不存在")
    return scheduler.run_quality_check(dict(rule))


@app.get("/api/quality/checks")
def list_quality_checks(limit: int = 50):
    with get_conn() as conn:
        return rows_to_dicts(conn.execute(
            "SELECT c.*, r.name AS rule_name, r.table_name FROM quality_checks c "
            "JOIN quality_rules r ON r.id=c.rule_id ORDER BY c.id DESC LIMIT ?",
            (min(limit, 500),)))


# ---------- 数据地图 ----------

@app.get("/api/catalog/tables")
def search_tables(keyword: str = ""):
    with get_conn() as conn:
        like = f"%{keyword}%"
        return rows_to_dicts(conn.execute(
            "SELECT * FROM catalog_tables WHERE table_name LIKE ? OR description LIKE ? "
            "ORDER BY layer, table_name", (like, like)))


@app.get("/api/catalog/tables/{table_id}")
def table_detail(table_id: int):
    with get_conn() as conn:
        table = conn.execute("SELECT * FROM catalog_tables WHERE id=?", (table_id,)).fetchone()
        if not table:
            raise HTTPException(404, "表不存在")
        columns = rows_to_dicts(conn.execute(
            "SELECT name, data_type, comment FROM catalog_columns WHERE table_id=? ORDER BY id",
            (table_id,)))
    result = dict(table)
    result["columns"] = columns
    return result


@app.get("/api/catalog/tables/{table_id}/lineage")
def table_lineage(table_id: int):
    with get_conn() as conn:
        table = conn.execute("SELECT table_name FROM catalog_tables WHERE id=?", (table_id,)).fetchone()
        if not table:
            raise HTTPException(404, "表不存在")
        name = table["table_name"]
        upstream = rows_to_dicts(conn.execute(
            "SELECT src_table, via FROM lineage WHERE dst_table=?", (name,)))
        downstream = rows_to_dicts(conn.execute(
            "SELECT dst_table, via FROM lineage WHERE src_table=?", (name,)))
    return {"table": name, "upstream": upstream, "downstream": downstream}
