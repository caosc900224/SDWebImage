# DataWorks 数据平台（Mini DataWorks）

一个仿阿里云 DataWorks 的轻量级一站式数据开发与治理平台，开箱即用，单机可跑。

## 功能模块

| 模块 | 说明 |
| --- | --- |
| 工作台 | 平台总览：数据源 / 任务 / 实例 / 质量规则统计 |
| 数据源管理 | 注册、查看、删除 MySQL / Oracle / OSS / Kafka 等数据源连接 |
| 数据集成 | 配置「源 → 目标」离线同步任务，一键试跑 |
| 数据开发 | 业务流程（工作流）+ 节点（SQL/Shell/同步），DAG 可视化，按依赖调度执行，支持 cron 定时调度与暂停/恢复 |
| 运维中心 | 任务实例列表、运行状态、运行日志，失败实例一键重跑 |
| 数据质量 | 表级质量规则（非空 / 唯一 / 行数波动），手动触发校验；工作流跑成功后自动校验关联表 |
| 数据地图 | 元数据目录：库、表、字段、负责人，关键字搜索，表级血缘（上下游） |

## 快速开始

```bash
cd dataworks-platform
pip install -r requirements.txt
./run.sh            # 或: uvicorn app.main:app --host 0.0.0.0 --port 8000
```

打开浏览器访问 <http://localhost:8000>，即可看到 Web 控制台。
首次启动会自动初始化 SQLite 库（`dataworks.db`）并写入一套演示数据
（电商数仓：ods → dwd → ads 三层工作流）。

## API 速览

所有接口均为 JSON REST，前缀 `/api`，完整交互文档见 <http://localhost:8000/docs>。

```text
GET    /api/overview                     平台总览统计
GET    /api/datasources                  数据源列表
POST   /api/datasources                  新建数据源
DELETE /api/datasources/{id}             删除数据源
POST   /api/datasources/{id}/test        测试连通性
GET    /api/sync-tasks                   同步任务列表
POST   /api/sync-tasks                   新建同步任务
POST   /api/sync-tasks/{id}/run          试跑同步任务
GET    /api/workflows                    工作流列表（含节点与依赖）
POST   /api/workflows                    新建工作流
POST   /api/workflows/{id}/nodes         新增节点（可声明上游依赖）
POST   /api/workflows/{id}/run           按 DAG 拓扑序运行整个工作流
POST   /api/workflows/{id}/pause         暂停定时调度
POST   /api/workflows/{id}/resume        恢复定时调度
GET    /api/instances                    任务实例（运维中心）
GET    /api/instances/{id}/log           实例运行日志
POST   /api/instances/{id}/rerun         重跑实例对应节点
GET    /api/quality/rules                质量规则列表
POST   /api/quality/rules                新建质量规则
POST   /api/quality/rules/{id}/check     触发一次质量校验
GET    /api/quality/checks               质量校验记录
GET    /api/catalog/tables?keyword=...   数据地图：搜索表
GET    /api/catalog/tables/{id}          表详情（含字段）
GET    /api/catalog/tables/{id}/lineage  表级血缘（上下游）
```

## 目录结构

```text
dataworks-platform/
├── app/
│   ├── main.py        # FastAPI 入口与全部 REST 路由
│   ├── database.py    # SQLite 连接与建表
│   ├── models.py      # Pydantic 请求模型
│   ├── scheduler.py   # DAG 拓扑排序与任务执行引擎
│   └── seed.py        # 演示数据初始化
├── web/index.html     # 单页 Web 控制台（原生 JS，无构建依赖）
├── requirements.txt
└── run.sh
```

## 说明

- 任务执行为模拟执行（写入实例与日志，不真正连库），便于演示调度、
  依赖与运维链路；接入真实引擎只需替换 `scheduler.py` 中的 `execute_node`。
- 数据全部落在本地 SQLite，删除 `dataworks.db` 即可重置平台。
