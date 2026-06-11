"""首次启动时写入演示数据：电商数仓 ods → dwd → ads 链路。"""
from .database import get_conn


LINEAGE = [
    ("trade.orders", "ods_orders", "sync_orders_2_ods"),
    ("ucenter.users", "ods_users", "sync_users_2_ods"),
    ("ods_orders", "dwd_trade_order_di", "dwd_trade_order_di"),
    ("ods_users", "dwd_trade_order_di", "dwd_trade_order_di"),
    ("dwd_trade_order_di", "ads_gmv_daily", "ads_gmv_daily"),
]


def _seed_lineage(conn) -> None:
    if conn.execute("SELECT COUNT(*) FROM lineage").fetchone()[0] == 0:
        conn.executemany(
            "INSERT INTO lineage(src_table, dst_table, via) VALUES (?,?,?)", LINEAGE)


def seed_if_empty() -> None:
    with get_conn() as conn:
        _seed_lineage(conn)
        if conn.execute("SELECT COUNT(*) FROM workflows").fetchone()[0] > 0:
            return

        ds = conn.executemany(
            "INSERT INTO datasources(name, type, host, port, database_, username, env, status) "
            "VALUES (?,?,?,?,?,?,?,?)",
            [
                ("order_mysql_prod", "mysql", "rm-prod.mysql.rds", 3306, "trade", "dw_reader", "prod", "ok"),
                ("user_mysql_prod", "mysql", "rm-prod2.mysql.rds", 3306, "ucenter", "dw_reader", "prod", "ok"),
                ("dw_maxcompute", "maxcompute", "service.odps", None, "dw_ecommerce", "dw_admin", "prod", "ok"),
                ("log_kafka", "kafka", "kafka-broker-01", 9092, "app_log", None, "prod", "ok"),
            ],
        )
        del ds

        conn.executemany(
            "INSERT INTO sync_tasks(name, source_id, source_table, target_id, target_table, mode) "
            "VALUES (?,?,?,?,?,?)",
            [
                ("sync_orders_2_ods", 1, "trade.orders", 3, "ods_orders", "incremental"),
                ("sync_users_2_ods", 2, "ucenter.users", 3, "ods_users", "full"),
            ],
        )

        conn.execute(
            "INSERT INTO workflows(name, owner, schedule, description) VALUES (?,?,?,?)",
            ("电商交易日报", "admin", "00 02 * * *", "每日 02:00 跑批：同步 → 明细加工 → 汇总报表"),
        )
        wf_id = conn.execute("SELECT id FROM workflows WHERE name='电商交易日报'").fetchone()[0]

        nodes = [
            ("ods_orders_sync", "sync", "sync_orders_2_ods"),
            ("ods_users_sync", "sync", "sync_users_2_ods"),
            ("dwd_trade_order_di", "sql",
             "INSERT OVERWRITE TABLE dwd_trade_order_di PARTITION(ds='${bizdate}')\n"
             "SELECT o.order_id, o.user_id, u.city, o.amount, o.created_at\n"
             "FROM ods_orders o JOIN ods_users u ON o.user_id = u.user_id\n"
             "WHERE o.ds='${bizdate}';"),
            ("ads_gmv_daily", "sql",
             "INSERT OVERWRITE TABLE ads_gmv_daily PARTITION(ds='${bizdate}')\n"
             "SELECT city, COUNT(1) order_cnt, SUM(amount) gmv\n"
             "FROM dwd_trade_order_di WHERE ds='${bizdate}' GROUP BY city;"),
        ]
        for name, node_type, content in nodes:
            conn.execute(
                "INSERT INTO nodes(workflow_id, name, node_type, content) VALUES (?,?,?,?)",
                (wf_id, name, node_type, content),
            )
        node_id = {r["name"]: r["id"] for r in conn.execute(
            "SELECT id, name FROM nodes WHERE workflow_id=?", (wf_id,))}
        conn.executemany(
            "INSERT INTO node_deps(node_id, upstream_id) VALUES (?,?)",
            [
                (node_id["dwd_trade_order_di"], node_id["ods_orders_sync"]),
                (node_id["dwd_trade_order_di"], node_id["ods_users_sync"]),
                (node_id["ads_gmv_daily"], node_id["dwd_trade_order_di"]),
            ],
        )

        conn.executemany(
            "INSERT INTO quality_rules(name, table_name, column_name, rule_type, threshold, severity) "
            "VALUES (?,?,?,?,?,?)",
            [
                ("订单主键唯一", "dwd_trade_order_di", "order_id", "unique", 0, "block"),
                ("订单金额非空", "dwd_trade_order_di", "amount", "not_null", 0.01, "warn"),
                ("GMV 行数波动", "ads_gmv_daily", "", "row_count", 0.15, "warn"),
            ],
        )

        tables = [
            ("dw_ecommerce", "ods_orders", "ods", "admin", "订单原始表（增量同步自 trade.orders）", 1284533,
             [("order_id", "BIGINT", "订单 ID"), ("user_id", "BIGINT", "用户 ID"),
              ("amount", "DECIMAL(16,2)", "订单金额"), ("created_at", "DATETIME", "下单时间"),
              ("ds", "STRING", "分区：业务日期")]),
            ("dw_ecommerce", "ods_users", "ods", "admin", "用户原始表（全量同步自 ucenter.users）", 98213,
             [("user_id", "BIGINT", "用户 ID"), ("city", "STRING", "城市"),
              ("register_at", "DATETIME", "注册时间"), ("ds", "STRING", "分区：业务日期")]),
            ("dw_ecommerce", "dwd_trade_order_di", "dwd", "admin", "交易订单明细日增量表", 1280112,
             [("order_id", "BIGINT", "订单 ID"), ("user_id", "BIGINT", "用户 ID"),
              ("city", "STRING", "下单城市"), ("amount", "DECIMAL(16,2)", "订单金额"),
              ("created_at", "DATETIME", "下单时间"), ("ds", "STRING", "分区：业务日期")]),
            ("dw_ecommerce", "ads_gmv_daily", "ads", "admin", "城市维度 GMV 日报", 342,
             [("city", "STRING", "城市"), ("order_cnt", "BIGINT", "订单数"),
              ("gmv", "DECIMAL(18,2)", "成交额"), ("ds", "STRING", "分区：业务日期")]),
        ]
        for db, table, layer, owner, desc, rows, cols in tables:
            conn.execute(
                "INSERT INTO catalog_tables(db_name, table_name, layer, owner, description, row_count) "
                "VALUES (?,?,?,?,?,?)",
                (db, table, layer, owner, desc, rows),
            )
            tid = conn.execute(
                "SELECT id FROM catalog_tables WHERE db_name=? AND table_name=?", (db, table)
            ).fetchone()[0]
            conn.executemany(
                "INSERT INTO catalog_columns(table_id, name, data_type, comment) VALUES (?,?,?,?)",
                [(tid, c, t, cm) for c, t, cm in cols],
            )
