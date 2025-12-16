### 项目架构与开发指南

---

#### 🚀 电影数据仓库项目 - 后端开发指南


#### 📂 1. 项目结构与你的地盘
我们采用 **Flask** 框架，核心原则是：**Controller 负责接客，Service 负责干活**。

```text
MovieWarehouse/
├── app/
│   ├── controllers/
│   │   └── query_api.py    # [严禁修改] 我(Member A)已经写好了所有接口入口，大家别动这个文件。
│   │
│   ├── services/           # [核心开发区] 这里是大家写代码的地方
│   │   ├── pg_service.py     -> Member A (我) 负责
│   │   ├── spark_service.py  -> Member B (大数据) 负责
│   │   └── neo4j_service.py  -> Member C (图数据库) 负责
│   │
│   └── utils/
│       └── timer.py        # 自动计时器，大家的方法都要加上 @measure_time 装饰器
│
├── config.py               # 数据库账号密码配置
└── run.py                  # 启动文件
```

#### 🛠️ 2. 你们需要做什么？

**Member B (Spark) & Member C (Neo4j):**
你们不需要管 HTTP 请求怎么处理，只需要在你们对应的 `_service.py` 文件里，把**空函数填满**。

举个例子，`query_by_time(granularity)` 这个函数：
1.  **Member B** 在 `spark_service.py` 里写 SparkSQL 代码查 Hive/Parquet。
2.  **Member C** 在 `neo4j_service.py` 里写 Cypher 语句查图库。
3.  **Member A** 在 `pg_service.py` 里写 SQL 查 Postgres。

#### ⚠️ 3. 必须遵守的“三大纪律” (Consistency Rules)

为了防止最后整合时报错，请务必遵守：

**规则一：方法名必须完全一致**
如果我在 `pg_service.py` 里叫 `query_director_stats`，你们的文件里也必须叫这个名字，**一个字母都不能差**。因为 Controller 是动态调用的。

**规则二：返回数据结构必须统一**
前端不管你是 Spark 还是 Neo4j，他只认一种格式。
所有查询函数返回的 `data` 必须是一个**列表 (List of Dictionaries)**。
*   ❌ 错误: `return "2005年有100部电影"`
*   ✅ 正确: `return [{"year": 2005, "count": 100}]`

**规则三：一定要加计时装饰器**
这次作业的核心是“性能比对”。你们写的每个查询函数上方，必须加上 `@measure_time`。
```python
from app.utils.timer import measure_time

class SparkService:
    @staticmethod
    @measure_time   # <--- 别忘了这个！它会自动计算函数运行时间并塞到返回结果里
    def query_by_time(granularity):
        # 你的代码...
```

#### 🔧 4. 开发环境建议

*   **Member B (Spark)**: 
    *   在 Windows 上跑 Spark 很难受。建议你在本地写好 PySpark 脚本，确认逻辑能跑通，然后把代码粘贴到 `spark_service.py` 里。
    *   注意：不要每次请求都 `SparkSession.builder...`，这样会极慢。我们会在 `SparkService` 初始化时建好全局 Session。

*   **Member C (Neo4j)**:
    *   确保你的 Cypher 语句在 Neo4j Browser 里能跑通，再复制到 Python 代码里。
    *   Python 驱动返回的 Result 对象不能直接 JSON 序列化，记得把结果转成 Python 的 `list` 或 `dict`。

