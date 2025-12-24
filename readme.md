# 🎬 电影数据仓库 (Movie Warehouse)

基于 PostgreSQL, Spark, Neo4j 的多引擎电影数据仓库对比系统。

## 📁 项目结构

```
movie_warehouse/
├── run.py                          # 应用启动入口
├── requirements.txt                # 依赖清单
├── app/
│   ├── __init__.py                 # Flask 应用工厂
│   ├── controllers/
│   │   ├── __init__.py
│   │   └── query_api.py            # API 接口定义 (含 Swagger 文档)
│   ├── services/
│   │   ├── __init__.py
│   │   ├── pg_service.py           # ✅ PostgreSQL 服务 (已完成)
│   │   ├── spark_service.py        # 📝 Spark 服务 (占位)
│   │   └── neo4j_service.py        # 📝 Neo4j 服务 (占位)
│   └── utils/
│       ├── __init__.py
│       └── timer.py                # 计时工具
```

## 🚀 快速启动

### 1. 安装依赖

```bash
pip install -r requirements.txt
```

### 2. 配置数据库

编辑 `app/services/pg_service.py` 中的 `DB_CONFIG`:

```python
DB_CONFIG = {
    "dbname": "movie",
    "user": "postgres",
    "password": "0000",
    "host": "223.6.249.247",
    "port": 5432
}
```

### 3. 启动服务

```bash
python run.py
```

### 4. 访问 API 文档

打开浏览器访问: http://localhost:8080/docs/

## 📚 API 接口列表

| 接口 | 方法 | 说明 |
|------|------|------|
| `/api/v1/stats/movies-by-time` | GET | 按时间统计电影数量 |
| `/api/v1/stats/movie-versions` | GET | 查询电影版本数 |
| `/api/v1/stats/director-works` | GET | 导演作品统计 |
| `/api/v1/stats/actor-works` | GET | 演员参演统计 |
| `/api/v1/stats/collaborations` | GET | 合作关系查询 (核心对比点) |
| `/api/v1/stats/genres` | GET | 类别统计 |
| `/api/v1/stats/high-rated` | GET | 高评分电影查询 |
| `/api/v1/stats/complex-filter` | POST | 多条件组合筛选 |
| `/api/v1/stats/popular-combos` | GET | 演员组合排行 |
| `/api/v1/lineage/movie/{id}` | GET | 电影血缘追踪 |
| `/api/v1/lineage/summary` | GET | ETL 统计总览 |
| `/api/v1/system/logs` | GET | 查询日志 |

## 🔧 通用参数

所有统计接口都支持 `engine` 参数：

- `pg` - PostgreSQL (默认)
- `spark` - Spark SQL
- `neo4j` - Neo4j

## 📊 返回格式

```json
{
  "code": 200,
  "message": "success",
  "data": {
    "engine": "pg",
    "execution_time_ms": 145.32,
    "results": [...],
    "movies": [...]
  }
}
```

## 👥 开发分工

| 成员 | 负责模块 |
|------|----------|
| Member A | 后端框架、Controller、PGService |
| Member B | Neo4jService |
| Member C | SparkService |
| Member D | 前端开发 |

## 📝 开发规范

1. **方法命名**: Service 方法名必须与 Controller 调用一致
2. **返回格式**: 必须返回 JSON 可序列化的字典/列表
3. **分页支持**: 明细数据需支持 `page` 和 `page_size` 参数
4. **执行时间**: 使用 `@measure_time_with_result` 装饰器自动记录