"""SQLite 连接管理与建表。"""
import sqlite3
from pathlib import Path

DB_PATH = Path(__file__).resolve().parent.parent / "dataworks.db"

SCHEMA = """
CREATE TABLE IF NOT EXISTS datasources (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    name        TEXT NOT NULL UNIQUE,
    type        TEXT NOT NULL,              -- mysql / oracle / oss / kafka ...
    host        TEXT NOT NULL,
    port        INTEGER,
    database_   TEXT,
    username    TEXT,
    env         TEXT NOT NULL DEFAULT 'dev',-- dev / prod
    status      TEXT NOT NULL DEFAULT 'unknown',
    created_at  TEXT NOT NULL DEFAULT (datetime('now', 'localtime'))
);

CREATE TABLE IF NOT EXISTS sync_tasks (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    name          TEXT NOT NULL UNIQUE,
    source_id     INTEGER NOT NULL REFERENCES datasources(id),
    source_table  TEXT NOT NULL,
    target_id     INTEGER NOT NULL REFERENCES datasources(id),
    target_table  TEXT NOT NULL,
    mode          TEXT NOT NULL DEFAULT 'full',  -- full / incremental
    created_at    TEXT NOT NULL DEFAULT (datetime('now', 'localtime'))
);

CREATE TABLE IF NOT EXISTS workflows (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    name        TEXT NOT NULL UNIQUE,
    owner       TEXT NOT NULL DEFAULT 'admin',
    schedule    TEXT NOT NULL DEFAULT '00 02 * * *',
    status      TEXT NOT NULL DEFAULT 'online',   -- online / paused
    description TEXT DEFAULT '',
    created_at  TEXT NOT NULL DEFAULT (datetime('now', 'localtime'))
);

CREATE TABLE IF NOT EXISTS nodes (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    workflow_id INTEGER NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    name        TEXT NOT NULL,
    node_type   TEXT NOT NULL DEFAULT 'sql',   -- sql / shell / sync
    content     TEXT DEFAULT '',
    UNIQUE(workflow_id, name)
);

CREATE TABLE IF NOT EXISTS node_deps (
    node_id     INTEGER NOT NULL REFERENCES nodes(id) ON DELETE CASCADE,
    upstream_id INTEGER NOT NULL REFERENCES nodes(id) ON DELETE CASCADE,
    PRIMARY KEY (node_id, upstream_id)
);

CREATE TABLE IF NOT EXISTS instances (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    node_id     INTEGER REFERENCES nodes(id),
    node_name   TEXT NOT NULL,
    workflow_id INTEGER REFERENCES workflows(id),
    trigger_    TEXT NOT NULL DEFAULT 'manual',  -- manual / schedule
    status      TEXT NOT NULL DEFAULT 'pending', -- pending/running/success/failed
    started_at  TEXT,
    finished_at TEXT,
    log         TEXT DEFAULT ''
);

CREATE TABLE IF NOT EXISTS quality_rules (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    name        TEXT NOT NULL UNIQUE,
    table_name  TEXT NOT NULL,
    column_name TEXT DEFAULT '',
    rule_type   TEXT NOT NULL,               -- not_null / unique / row_count
    threshold   REAL NOT NULL DEFAULT 0,     -- 允许的异常比例 / 波动比例
    severity    TEXT NOT NULL DEFAULT 'warn' -- warn / block
);

CREATE TABLE IF NOT EXISTS quality_checks (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    rule_id     INTEGER NOT NULL REFERENCES quality_rules(id) ON DELETE CASCADE,
    checked_at  TEXT NOT NULL DEFAULT (datetime('now', 'localtime')),
    passed      INTEGER NOT NULL,
    detail      TEXT DEFAULT ''
);

CREATE TABLE IF NOT EXISTS catalog_tables (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    db_name     TEXT NOT NULL,
    table_name  TEXT NOT NULL,
    layer       TEXT NOT NULL DEFAULT 'ods',  -- ods / dwd / dws / ads
    owner       TEXT NOT NULL DEFAULT 'admin',
    description TEXT DEFAULT '',
    row_count   INTEGER NOT NULL DEFAULT 0,
    UNIQUE(db_name, table_name)
);

CREATE TABLE IF NOT EXISTS catalog_columns (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    table_id    INTEGER NOT NULL REFERENCES catalog_tables(id) ON DELETE CASCADE,
    name        TEXT NOT NULL,
    data_type   TEXT NOT NULL,
    comment     TEXT DEFAULT ''
);

CREATE TABLE IF NOT EXISTS lineage (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    src_table   TEXT NOT NULL,
    dst_table   TEXT NOT NULL,
    via         TEXT DEFAULT '',   -- 产生该血缘的任务/节点名
    UNIQUE(src_table, dst_table)
);
"""

# 老库升级：为已存在的表补充新增列
MIGRATIONS = [
    "ALTER TABLE workflows ADD COLUMN status TEXT NOT NULL DEFAULT 'online'",
]


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_db() -> None:
    with get_conn() as conn:
        conn.executescript(SCHEMA)
        for migration in MIGRATIONS:
            try:
                conn.execute(migration)
            except sqlite3.OperationalError:
                pass  # 列已存在


def rows_to_dicts(rows) -> list[dict]:
    return [dict(r) for r in rows]
