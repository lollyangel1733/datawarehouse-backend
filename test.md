

🤖 项目交接文档：电影数据仓库 (Movie Warehouse)

我是项目负责人 Member A。我们正在开发一个基于 PostgreSQL, Spark, Neo4j 的多引擎电影数据仓库对比系统。
目前环境是 Windows Server，数据库名 movie。
数据已经完成了 ETL，存入了 Postgres 的 ODS 层和 DW 层。 后端 Flask 框架已搭建，但业务逻辑层（Service）尚未实现。

请仔细阅读以下数据库结构和后端架构，接下来的任务是编写 Python 代码实现具体的查询逻辑。

1. 📚 数据库 Schema (PostgreSQL)

数据库名称: movie
架构包含 ods (原始层) 和 dw (维度数仓层)。

A. 原始数据层 (ODS)

表名: ods.movie_raw
用途: 存储从 CSV 导入的原始清洗数据，大宽表。
字段:

asin (TEXT): 业务主键 (Product ID)

title (TEXT): 电影标题

avg_score (NUMERIC): 用户平均评分

director_raw (TEXT): 导演字符串 (逗号分隔，如 "A, B")

actors_raw (TEXT): 演员字符串

genres_raw (TEXT): 类别字符串

release_date (TEXT): 原始日期字符串

edition_info (TEXT): 版本信息 (DVD, VHS等)

runtime_minutes (NUMERIC): 时长(分钟)

language (TEXT): 语言

mpaa_rating (TEXT): 分级

merged_from (TEXT): 合并来源ID字符串

merged_count (INTEGER): 合并数量

source (TEXT): 数据来源平台 (Amazon等)

imdb_id (TEXT): IMDB 关联ID

B. 数据仓库层 (DW - Star Schema)

已完成数据分发，所有 ID 均建立了索引。

1. 事实表: dw.fact_movie (存储电影核心指标)

asin (VARCHAR 255): PK, 电影唯一ID

title (TEXT): 标题

release_date (DATE): 上映日期

release_year (INT): 上映年份 (从日期提取)

mpaa_rating (TEXT): 分级

avg_score (NUMERIC): 评分

imdb_id (VARCHAR 255): IMDB ID

source_count (INT): 版本合并数量

primary_source (TEXT): 主要来源平台

runtime_minutes (NUMERIC): 时长

2. 维度表

dw.dim_person: 人物维表 (演员+导演)

person_id (SERIAL): PK

person_name (TEXT): 原始名

cleaned_name (TEXT): 清洗名 (小写+去空格)

dw.dim_genre: 类别维表

genre_id (SERIAL): PK

genre_name (TEXT): 类别名

dw.dim_time: 时间维表 (1900-2030)

date_key (DATE), year, quarter, month, day_of_week

3. 桥接表 (关联关系)

dw.bridge_movie_actor: 电影 <-> 演员

asin (FK), person_id (FK)

dw.bridge_movie_director: 电影 <-> 导演

asin (FK), person_id (FK)

dw.bridge_movie_genre: 电影 <-> 类别

asin (FK), genre_id (FK)

4. 血缘表

dw.rel_movie_source: 记录合并关系

main_asin: 合并后的主ID

source_asin: 被合并的原始ID (来源)

2. 🏗️ 后端架构 (Flask)

采用 Controller-Service 模式。

已完成部分

Controller (app/controllers/query_api.py):

定义了 9 个 API 接口（如 /stats/movies-by-time, /stats/collaborations 等）。

接收前端请求，解析 engine 参数 (pg, spark, neo4j)。

动态调用对应的 Service 类。

工具类 (app/utils/timer.py):

提供了 @measure_time 装饰器，用于自动记录函数执行耗时。

待开发部分 (你的任务)

你需要重点完善 Service 层 的代码，尤其是 PostgreSQL 的实现。

文件位置: app/services/pg_service.py
类结构:

code
Python
download
content_copy
expand_less
class PGService:
    @staticmethod
    @measure_time
    def query_by_time(granularity='year'):
        # 待实现
        pass
    
    # ... 其他8个对应接口的方法
开发规范 (必须遵守)

方法名一致性: Service 中的方法名必须与 Controller 调用的名称完全一致 (例如 query_by_time, query_collaborations, query_popular_combos)。

返回格式: 必须返回 JSON 可序列化的字典或列表。

格式示例: [{"year": 2005, "count": 100}, {"year": 2006, "count": 120}]

数据库连接: 使用 psycopg2 连接 movie 数据库。注意处理游标关闭。

🎯 你的任务

请根据以上数据库结构，帮我编写 app/services/pg_service.py 的完整代码。
需要实现以下逻辑（对应 Controller 的需求）：

这是完整的API文档：
最后更新时间: 2025-12-14 适用对象: 前端开发 (Member D), 后端开发 (Member A), 数据库负责 (Member B, C) 协议: HTTP/1.1 数据格式: JSON
1. 通用说明 (General)
1.1 基础路径 (Base URL)
http://<服务器IP>:8080/api/v1
1.2 统一响应格式 (Standard Response)
所有接口（除非特殊说明）均返回以下 JSON 结构。前端应根据 code 判断请求是否成功。
{
  "code": 200,          // 业务状态码：200 成功, 500 服务器错误, 400 参数错误
  "message": "success", // 提示信息，报错时显示具体错误原因
  "data": { ... }       // 具体业务数据，如果是列表通常是数组
}
1.3 核心参数：Engine (引擎选择)
由于我们需要对比三个数据库的性能，所有查询类接口都必须包含 engine 参数。
- pg: PostgreSQL (关系型)
- spark: Spark SQL (分布式)
- neo4j: Neo4j (图数据库)
1.4 评分规则 (Score Rules)
- 评分范围：0.0 到 5.0
- 精度：保留一位小数（例如 4.5）
- 所有接口中的评分相关字段（如 min_score、avg_score、score）均遵守上述范围与精度
2. 统计分析与性能对比接口 (Analytics & Benchmark)
设计思路： 前端在点击“执行查询”按钮时，建议并发发送 3 个请求（参数 engine 分别为 pg, spark, neo4j）。这样前端可以分别收到响应，谁先回来谁先展示，并动态渲染进度条。
2.1 按时间查询、统计电影数量
场景描述： 对应查询需求1。统计每年/每月/每季度的电影发布数量。
- URL: /stats/movies-by-time
- Method: GET
- Params:
  - engine (Required): pg | spark | neo4j
  - granularity (Optional): year (默认) | month | quarter | day_of_week
  - time_value (Optional): 指定时间点（如 2005、2005-07、2005-Q3、Tuesday）
  - limit (Optional): 返回电影明细条数（默认 10）
- Response:
{
  "code": 200,
  "message": "success",
  "data": {
    "engine": "pg",
    "execution_time_ms": 145,  // 核心字段：执行耗时（毫秒）
    "results": [
      { "time_point": "2003", "count": 1502 },
      { "time_point": "2004", "count": 2301 },
      ...
    ]
    "movies": [
      { "title": "The Lord of the Rings: The Return of the King", "urls": ["http://amazon.com/dp/XXXX"] },
      { "title": "Lost in Translation", "urls": ["http://amazon.com/dp/YYYY"] }
    ]
  }
}
2.2 按电影名称查询统计版本数
场景描述： 对应查询需求2。查询某部电影有多少个不同版本（DVD, Blu-ray等）。
- URL: /stats/movie-versions
- Method: GET
- Params:
  - engine (Required): pg | spark | neo4j
  - title (Optional): 电影名称模糊搜索，如 "Harry Potter"
- Response:
{
  "code": 200,
  "message": "success",
  "data": {
    "engine": "spark",
    "execution_time_ms": 2500,
    "results": [
      { 
          "title": "Harry Potter and the Sorcerer's Stone", 
          "version_count": 12, 
          "urls": ["http://amazon.com/dp/B001", "http://amazon.com/dp/B002"] 
      },
      {    
          "title": "Harry Potter and the Chamber of Secrets", 
          "version_count": 8, 
          "urls": ["http://amazon.com/dp/B003"] }
    ]
  }
}
2.3 导演作品查询统计
场景描述： 对应查询需求3。统计导演执导的电影数量。
- URL: /stats/director-works
- Method: GET
- Params:
  - engine (Required): pg | spark | neo4j
  - director_name (Optional): 导演名字，为空则返回Top 10高产导演
- Response:
{
  "code": 200,
  "data": {
    "engine": "neo4j",
    "execution_time_ms": 50,
    "results": [
      { "name": "Steven Spielberg", "movie_count": 45 },
    ]
    movies": [
      { "title": "Jurassic Park", "urls": ["http://amazon.com/dp/JP001"] },
      { "title": "Schindler's List", "urls": ["http://amazon.com/dp/SL001"] }
    ]
  }
}
2.4 演员参演查询统计
场景描述： 对应查询需求4。
- URL: /stats/actor-works
- Method: GET
- Params:
  - engine: pg | spark | neo4j
  - actor_name: 演员名字
- Response:
{
  "code": 200,
  "data": {
    "engine": "pg",
    "execution_time_ms": 120,
    "results": [
       { "name": "Tom Hanks", "role_type": "Main Actor", "count": 30 },
       { "name": "Tom Hanks", "role_type": "Supporting", "count": 5 }
    ]
    "movies": [
      { "title": "Forrest Gump", "urls": ["http://amazon.com/dp/FG001"] },
      { "title": "Saving Private Ryan", "urls": ["http://amazon.com/dp/SPR001"] }
    ]
  }
}
2.5 经常合作的组合 (复杂关联查询)
场景描述： 对应查询需求5 & 8。这是图数据库的强项。查询经常合作的 演员+导演 或 演员+演员。
- URL: /stats/collaborations
- Method: GET
- Params:
  - engine: pg | spark | neo4j
  - type: actor_actor (演员之间) | director_actor (导演与演员)
  - min_count: 最少合作次数 (默认3)
- Response:
{
  "code": 200,
  "data": {
    "engine": "neo4j",
    "execution_time_ms": 35, // 预期此处Neo4j极快
    "results": [
      { 
          "person1": "Johnny Depp", 
          "person2": "Tim Burton", 
          "collab_count": 8, 
          "movies": [ { "title": "Edward Scissorhands", "urls": ["http://amazon.com/dp/ES001"] } ] 
      },
      {     
          "person1": "Leonardo DiCaprio", 
          "person2": "Martin Scorsese", 
          "collab_count": 5, 
          "movies": [ { "title": "The Wolf of Wall Street", "urls": ["http://amazon.com/dp/WWS001"] } ] 
          }
    ]
  }
}
2.6 电影类别查询统计
场景描述： 对应查询需求6。Action, Adventure 等分布。
- URL: /stats/genres
- Method: GET
- Params: engine: pg | spark | neo4j
- Response:
{
  "code": 200,
  "data": {
    "engine": "pg",
    "execution_time_ms": 80,
    "results": [
      { "genre": "Action", "count": 15000 },
      { "genre": "Comedy", "count": 12000 }
    ]
     "movies": [
      { "title": "Mad Max: Fury Road", "urls": ["http://amazon.com/dp/MM001"] },
      { "title": "Die Hard", "urls": ["http://amazon.com/dp/DH001"] }
    ]
  }
}
2.7 高评分电影查询查询
场景描述： 对应查询需求7。
- URL: /stats/high-rated
- Method: GET
- Params:
  - engine: pg | spark | neo4j
  - min_score: 最低分 (0.0-5.0，一位小数 (如 4.5))
- Response:
{
  "code": 200,
  "data": {
    "engine": "spark",
    "execution_time_ms": 3100,
    "results": [
      { 
      "title": "The Shawshank Redemption", 
      "avg_score": 4.9, 
      "review_count": 5000 
      "urls": ["http://amazon.com/dp/SSR001"]
      }
    ]
  }
}
2.8 多条件组合筛选 (Complex Query)
场景描述： 对应作业要求中的“按照上述条件的组合查询和统计”。允许用户同时输入年份、类别、评分等条件进行筛选。
- URL: /stats/complex-filter
- Method: POST (注意是 POST，因为参数可能较多)
- Content-Type: application/json
- Request Body:
- codeJSON
{
  "engine": "pg",// 必选: pg | spark | neo4j
  "year": 2005,// 可选: 年份
  "genre": "Action", // 可选: 类别
  "min_score": 4.0, // 可选: 最低评分
  "director": "Steven Spielberg", // 可选: 导演名
  "limit": 10 // 可选: 返回条数限制
}
- Response:
- codeJSON
{
  "code": 200,
  "message": "success",
  "data": {
    "engine": "pg",
    "execution_time_ms": 120,
    "results": [
      {
        "title": "War of the Worlds",
        "year": 2005,
        "score": 4.2,
        "genre": "Action",
        "director": "Steven Spielberg"，
        "urls": ["http://amazon.com/dp/WOTW001"]
      },
      ...
    ]
  }
}
2.9 新增——最受关注的演员组合排行
- URL: /stats/popular-combos
- Method: GET
- Params:
  - engine (Required): pg | spark | neo4j
  - size (Required): 组合人数 2 | 3
  - genre (Optional): 限定类别
  - limit (Optional): 返回条数（默认 10）
- Response:
{
  "code": 200,
  "data": {
    "engine": "neo4j",
    "execution_time_ms": 80,
    "results": [
      {
        "combo": ["Actor A", "Actor B"],
        "review_count_total": 25000,
        "movies": [
          { "title": "Blockbuster X", "urls": ["http://amazon.com/dp/BX001"] }
        ]
      }
    ]
  }
}
3. 数据血缘与详细信息 (Lineage & Details)
3.1 电影详情与血缘追踪
场景描述： 在查看某部具体电影时，展示其合并前的来源。前端展示“血缘树”图表。
- URL: /lineage/movie/{movieId}
- Method: GET
- Response:
{
  "code": 200,
  "data": {
    "merged_movie": {
      "id": "M1001",
      "title": "Harry Potter and the Sorcerer's Stone",
      "year": 2001
    },
    "source_nodes": [ // 来源数据（合并前的原始网页）
      { "source_id": "RAW_001", "url": "[http://amazon.com/dp/B001](http://amazon.com/dp/B001)", "format": "DVD", "title_on_page": "Harry Potter 1 (DVD)" },
      { "source_id": "RAW_002", "url": "[http://amazon.com/dp/B002](http://amazon.com/dp/B002)", "format": "Blu-ray", "title_on_page": "Harry Potter & Sorcerer's Stone BD" }
    ],
    "etl_rules_applied": [ // 记录应用了哪些合并规则
      "Title Similarity > 0.9",
      "Director Match"
    ]
  }
}
3.2 溯源总览统计
场景描述： 回答项目要求中的“过滤了多少非电影数据”、“哈利波特合并了多少网页”等。
- URL: /lineage/summary
- Method: GET
- Response:
{
  "code": 200,
  "data": {
    "total_raw_records": 253059,
    "non_movie_filtered": 45000,
    "final_movie_count": 150000,
    "harry_potter_stats": {
       "total_versions": 56,
       "merged_pages": 120
    }
  }
}
4. 系统日志 (System Logs)
4.1 获取查询历史日志
场景描述： 对应项目要求“日志表：记录历史的查询内容和执行性能”。前端用于展示表格。
- URL: /system/logs
- Method: GET
- Params:
  - page: 页码 (默认1)
  - size: 每页数量 (默认20)
- Response:
{
  "code": 200,
  "data": {
    "total": 105,
    "rows": [
      {
        "id": 1,
        "query_type": "collaborations",
        "params": "{type: actor_actor}",
        "execution_time_pg": 500,
        "execution_time_spark": 2000,
        "execution_time_neo4j": 50,
        "timestamp": "2023-10-25 14:30:00"
      }
    ]
  }
}
这是目前的query_api.py
from flask import Blueprint, request, jsonify
# 引入之前定义的服务类（请确保文件存在）
from app.services.pg_service import PGService
from app.services.spark_service import SparkService
from app.services.neo4j_service import Neo4jService
import traceback

query_bp = Blueprint('query', __name__)

# --- 工具函数 ---

def get_service(engine_type):
    """根据 engine 参数返回对应的 Service 类"""
    engine_type = engine_type.lower()
    if engine_type == 'spark':
        return SparkService
    elif engine_type == 'neo4j':
        return Neo4jService
    else:
        return PGService # 默认 PG

def build_response(data=None, message="success", code=200):
    """统一响应格式构造器"""
    return jsonify({
        "code": code,
        "message": message,
        "data": data
    })

def error_response(msg, code=500):
    """统一错误响应"""
    return jsonify({
        "code": code,
        "message": str(msg),
        "data": None
    })

# --- 2. 统计分析与性能对比接口 ---

@query_bp.route('/stats/movies-by-time', methods=['GET'])
def stats_by_time():
    """
    按时间统计电影数量
    这个接口用于统计每年/每月/每季度的电影发布数量。
    ---
    tags:
      - "2. 统计分析与性能对比接口"
    parameters:
      - name: engine
        in: query
        type: string
        enum: ['pg', 'spark', 'neo4j']
        required: true
        description: "选择查询引擎。注意：目前只有 'pg' 可用。"
      - name: granularity
        in: query
        type: string
        enum: ['year', 'month']
        default: 'year'
        description: "统计的时间粒度 (年/月)。"
    responses:
      200:
        description: 查询成功
        schema:
          type: object
          properties:
            code:
              type: integer
              example: 200
            message:
              type: string
              example: "success"
            data:
              type: array
              items:
                type: object
                properties:
                  time_point:
                    type: string
                    example: "2005"
                  count:
                    type: integer
                    example: 1234
    """
    try:
        engine = request.args.get('engine', 'pg')
        granularity = request.args.get('granularity', 'year')
        
        # 调用对应服务的业务逻辑
        service = get_service(engine)
        result_data = service.query_by_time(granularity)
        
        return build_response(data=result_data)
    except Exception as e:
        print(traceback.format_exc())
        return error_response(f"查询失败: {str(e)}")

@query_bp.route('/stats/movie-versions', methods=['GET'])
def stats_movie_versions():
    """
    2.2 按电影名称查询版本数
    ---
    parameters:
      - name: engine
        in: query
        required: true
      - name: title
        in: query
        type: string
        description: 电影名称模糊搜索
    """
    try:
        engine = request.args.get('engine', 'pg')
        title = request.args.get('title', '')
        
        service = get_service(engine)
        result_data = service.query_movie_versions(title)
        
        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)

@query_bp.route('/stats/director-works', methods=['GET'])
def stats_director_works():
    """
    2.3 导演作品统计
    ---
    parameters:
      - name: engine
        in: query
        required: true
      - name: director_name
        in: query
        type: string
    """
    try:
        engine = request.args.get('engine', 'pg')
        director_name = request.args.get('director_name', '')
        
        result_data = get_service(engine).query_director_stats(director_name)
        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)

@query_bp.route('/stats/actor-works', methods=['GET'])
def stats_actor_works():
    """
    2.4 演员参演统计
    ---
    parameters:
      - name: engine
        in: query
        required: true
      - name: actor_name
        in: query
        type: string
        required: true
    """
    try:
        engine = request.args.get('engine', 'pg')
        actor_name = request.args.get('actor_name', '')
        
        result_data = get_service(engine).query_actor_stats(actor_name)
        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)

@query_bp.route('/stats/collaborations', methods=['GET'])
def stats_collaborations():
    """
    2.5 经常合作的组合 (核心对比点)
    ---
    parameters:
      - name: engine
        in: query
        required: true
      - name: type
        in: query
        enum: ['actor_actor', 'director_actor']
        default: 'actor_actor'
      - name: min_count
        in: query
        type: integer
        default: 3
    """
    try:
        engine = request.args.get('engine', 'pg')
        c_type = request.args.get('type', 'actor_actor')
        min_count = int(request.args.get('min_count', 3))
        
        result_data = get_service(engine).query_collaborations(c_type, min_count)
        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)

@query_bp.route('/stats/genres', methods=['GET'])
def stats_genres():
    """
    2.6 电影类别统计
    """
    try:
        engine = request.args.get('engine', 'pg')
        result_data = get_service(engine).query_genre_stats()
        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)

@query_bp.route('/stats/high-rated', methods=['GET'])
def stats_high_rated():
    """
    2.7 高评分电影查询
    ---
    parameters:
      - name: engine
        in: query
      - name: min_score
        in: query
        type: number
        default: 4.5
    """
    try:
        engine = request.args.get('engine', 'pg')
        min_score = float(request.args.get('min_score', 4.5))
        
        result_data = get_service(engine).query_high_rated(min_score)
        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)

# [新增补充] 2.8 组合筛选接口 (满足作业要求的"上述条件组合")
@query_bp.route('/stats/complex-filter', methods=['POST'])
def stats_complex_filter():
    """
    2.8 多条件组合筛选 (POST请求)
    ---
    parameters:
      - name: body
        in: body
        schema:
          type: object
          properties:
             year: {type: integer}
             genre: {type: string}
             min_score: {type: number}
             engine: {type: string}
    """
    try:
        req_json = request.json or {}
        engine = req_json.get('engine', 'pg')
        
        # 传递整个JSON给Service层处理
        result_data = get_service(engine).query_complex_filter(req_json)
        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)


@query_bp.route('/stats/popular-combos', methods=['GET'])
def stats_popular_combos():
    """
    2.9 最受关注的演员组合排行 (基于评论数)
    ---
    parameters:
      - name: engine
        in: query
        required: true
        type: string
        enum: ['pg', 'spark', 'neo4j']
      - name: size
        in: query
        required: true
        type: integer
        enum: [2, 3]
        description: 组合人数 (2人组或3人组)
      - name: genre
        in: query
        type: string
        description: 限定电影类别 (可选)
      - name: limit
        in: query
        type: integer
        default: 10
    """
    try:
        engine = request.args.get('engine', 'pg')
        size = int(request.args.get('size', 2))
        genre = request.args.get('genre', None) # None 表示不限类别
        limit = int(request.args.get('limit', 10))
        
        # 调用 Service 对应方法
        result_data = get_service(engine).query_popular_combos(size, genre, limit)
        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)
# --- 3. 数据血缘与详细信息 ---

@query_bp.route('/lineage/movie/<movie_id>', methods=['GET'])
def lineage_movie_detail(movie_id):
    """
    3.1 电影详情与血缘追踪
    注意：此接口通常只需要 PG 提供数据即可，不需要对比 Spark/Neo4j
    """
    try:
        # 这里指定用 PG，因为血缘表在 PG 里
        result_data = PGService.query_movie_lineage(movie_id)
        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)

@query_bp.route('/lineage/summary', methods=['GET'])
def lineage_summary():
    """
    3.2 溯源总览统计
    """
    try:
        result_data = PGService.query_etl_summary()
        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)


# --- 4. 系统日志 ---

@query_bp.route('/system/logs', methods=['GET'])
def system_logs():
    """
    4.1 获取查询历史日志
    """
    try:
        page = int(request.args.get('page', 1))
        size = int(request.args.get('size', 20))
        
        result_data = PGService.query_system_logs(page, size)
        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)
这是目前的pg_service
import psycopg2
from psycopg2.extras import RealDictCursor
from app.utils.timer import measure_time

# 数据库配置
DB_CONFIG = {
    "dbname": "movie",
    "user": "postgres",
    "password": "0000", 
    "host": "223.6.249.247",
    "port": 5432
}

class PGService:

    @staticmethod
    def _get_connection():
        """获取数据库连接"""
        conn = psycopg2.connect(**DB_CONFIG)
        return conn

    @staticmethod
    def _execute_query(query, params=None):
        """通用查询执行器"""
        conn = None
        cur = None
        try:
            conn = PGService._get_connection()
            cur = conn.cursor(cursor_factory=RealDictCursor)
            cur.execute(query, params)
            if cur.description:
                result = cur.fetchall()
            else:
                result = None
            conn.commit()
            return result
        except Exception as e:
            if conn: conn.rollback()
            raise e
        finally:
            if cur: cur.close()
            if conn: conn.close()

    # --- 2.1 按时间统计 (聚合查询，无需分页) ---
    @staticmethod
    @measure_time
    def query_by_time(granularity='year'):
        if granularity == 'month':
            sql = """
                SELECT TO_CHAR(release_date, 'YYYY-MM') as time_point, COUNT(*) as count 
                FROM dw.fact_movie 
                WHERE release_date IS NOT NULL 
                GROUP BY 1 ORDER BY 1
            """
        else:
            sql = """
                SELECT release_year as time_point, COUNT(*) as count 
                FROM dw.fact_movie 
                WHERE release_year IS NOT NULL 
                GROUP BY 1 ORDER BY 1
            """
        return PGService._execute_query(sql)

    # --- 2.2 按电影名称查询版本数 (增加分页) ---
    @staticmethod
    @measure_time
    def query_movie_versions(title, page=1, page_size=20):
        offset = (page - 1) * page_size
        sql = """
            SELECT asin, title, release_year, source_count, primary_source
            FROM dw.fact_movie
            WHERE title ILIKE %s
            ORDER BY source_count DESC
            LIMIT %s OFFSET %s
        """
        return PGService._execute_query(sql, (f"%{title}%", page_size, offset))

    # --- 2.3 导演作品统计 (增加分页) ---
    @staticmethod
    @measure_time
    def query_director_stats(director_name, page=1, page_size=20):
        offset = (page - 1) * page_size
        # 如果未指定导演，返回 Top 高产导演 (聚合)
        if not director_name:
            sql = """
                SELECT p.person_name as name, COUNT(b.asin) as movie_count
                FROM dw.bridge_movie_director b
                JOIN dw.dim_person p ON b.person_id = p.person_id
                GROUP BY p.person_name
                ORDER BY movie_count DESC
                LIMIT %s OFFSET %s
            """
            return PGService._execute_query(sql, (page_size, offset))
        
        # 如果指定了导演，返回具体电影列表 (明细)
        sql = """
            SELECT f.title, f.release_year, f.avg_score, f.asin
            FROM dw.fact_movie f
            JOIN dw.bridge_movie_director b ON f.asin = b.asin
            JOIN dw.dim_person p ON b.person_id = p.person_id
            WHERE p.cleaned_name = LOWER(%s) OR p.person_name ILIKE %s
            ORDER BY f.release_year DESC
            LIMIT %s OFFSET %s
        """
        return PGService._execute_query(sql, (director_name, f"%{director_name}%", page_size, offset))

    # --- 2.4 演员参演统计 (增加分页) ---
    @staticmethod
    @measure_time
    def query_actor_stats(actor_name, page=1, page_size=20):
        offset = (page - 1) * page_size
        sql = """
            SELECT f.title, f.release_year, f.avg_score, f.asin
            FROM dw.fact_movie f
            JOIN dw.bridge_movie_actor b ON f.asin = b.asin
            JOIN dw.dim_person p ON b.person_id = p.person_id
            WHERE p.cleaned_name = LOWER(%s) OR p.person_name ILIKE %s
            ORDER BY f.release_year DESC
            LIMIT %s OFFSET %s
        """
        return PGService._execute_query(sql, (actor_name, f"%{actor_name}%", page_size, offset))

    # --- 2.5 经常合作的组合 (排行类查询，通常使用 Limit) ---
    @staticmethod
    @measure_time
    def query_collaborations(c_type, min_count, limit=50):
        """
        Rank 查询通常不需要 offset，而是直接取 Top N
        """
        if c_type == 'director_actor':
            sql = """
                SELECT 
                    pd.person_name as person1, 
                    pa.person_name as person2, 
                    COUNT(bd.asin) as collab_count
                FROM dw.bridge_movie_director bd
                JOIN dw.bridge_movie_actor ba ON bd.asin = ba.asin
                JOIN dw.dim_person pd ON bd.person_id = pd.person_id
                JOIN dw.dim_person pa ON ba.person_id = pa.person_id
                GROUP BY pd.person_name, pa.person_name
                HAVING COUNT(bd.asin) >= %s
                ORDER BY collab_count DESC
                LIMIT %s
            """
        else:
            # actor_actor
            sql = """
                SELECT 
                    p1.person_name as person1, 
                    p2.person_name as person2, 
                    COUNT(b1.asin) as collab_count
                FROM dw.bridge_movie_actor b1
                JOIN dw.bridge_movie_actor b2 ON b1.asin = b2.asin
                JOIN dw.dim_person p1 ON b1.person_id = p1.person_id
                JOIN dw.dim_person p2 ON b2.person_id = p2.person_id
                WHERE b1.person_id < b2.person_id
                GROUP BY p1.person_name, p2.person_name
                HAVING COUNT(b1.asin) >= %s
                ORDER BY collab_count DESC
                LIMIT %s
            """
        return PGService._execute_query(sql, (min_count, limit))

    # --- 2.6 类别统计 (聚合，无分页) ---
    @staticmethod
    @measure_time
    def query_genre_stats():
        sql = """
            SELECT g.genre_name as genre, COUNT(bg.asin) as count
            FROM dw.dim_genre g
            JOIN dw.bridge_movie_genre bg ON g.genre_id = bg.genre_id
            GROUP BY g.genre_name
            ORDER BY count DESC
        """
        return PGService._execute_query(sql)

    # --- 2.7 高评分电影 (增加分页) ---
    @staticmethod
    @measure_time
    def query_high_rated(min_score, page=1, page_size=20):
        offset = (page - 1) * page_size
        sql = """
            SELECT title, avg_score, release_year, source_count
            FROM dw.fact_movie
            WHERE avg_score >= %s
            ORDER BY avg_score DESC, source_count DESC
            LIMIT %s OFFSET %s
        """
        return PGService._execute_query(sql, (min_score, page_size, offset))

    # --- 2.8 多条件组合筛选 (重要：完全动态化 + 分页) ---
    @staticmethod
    @measure_time
    def query_complex_filter(filters):
        """
        filters: {
            'year': 2005, 'genre': 'Action', 'min_score': 4.0, 
            'director': 'Name', 'page': 1, 'limit': 20
        }
        """
        page = filters.get('page', 1)
        limit = filters.get('limit', 20)
        offset = (page - 1) * limit

        base_sql = "SELECT DISTINCT f.asin, f.title, f.release_year, f.avg_score FROM dw.fact_movie f "
        joins = ""
        where_clauses = ["1=1"]
        params = []

        # 1. 年份
        if filters.get('year'):
            where_clauses.append("f.release_year = %s")
            params.append(filters['year'])
        
        # 2. 评分
        if filters.get('min_score'):
            where_clauses.append("f.avg_score >= %s")
            params.append(filters['min_score'])

        # 3. 类别 (需 JOIN)
        if filters.get('genre'):
            joins += """
                JOIN dw.bridge_movie_genre bg ON f.asin = bg.asin
                JOIN dw.dim_genre g ON bg.genre_id = g.genre_id
            """
            where_clauses.append("g.genre_name = %s")
            params.append(filters['genre'])

        # 4. 导演 (需 JOIN)
        if filters.get('director'):
            joins += """
                JOIN dw.bridge_movie_director bd ON f.asin = bd.asin
                JOIN dw.dim_person pd ON bd.person_id = pd.person_id
            """
            where_clauses.append("pd.person_name ILIKE %s")
            params.append(f"%{filters['director']}%")

        # 拼接 SQL
        final_sql = f"""
            {base_sql} 
            {joins} 
            WHERE {' AND '.join(where_clauses)} 
            ORDER BY f.release_year DESC, f.avg_score DESC
            LIMIT %s OFFSET %s
        """
        params.extend([limit, offset])
        
        return PGService._execute_query(final_sql, tuple(params))

    # --- 2.9 最受关注的演员组合 (Top N) --- [临时修复版]
    @staticmethod
    @measure_time
    def query_popular_combos(size=2, genre=None, limit=10):
        """
        临时修复版：在查询时过滤掉已知的脏数据
        """
        # 1. 定义垃圾数据黑名单 (使用清洗后的名称)
        blacklist = (
            'report', 'read more', 'verified purchase', 'helpful', 
            'comment', 'people found this helpful', 'one person found this helpful'
        )
        
        # 2. 准备 SQL 模板和参数
        filter_sql = ""
        params = []

        if genre:
            filter_sql = """
                JOIN dw.bridge_movie_genre bg ON t1.asin = bg.asin
                JOIN dw.dim_genre g ON bg.genre_id = g.genre_id AND g.genre_name = %s
            """
        
        if size == 2:
            sql = f"""
                SELECT 
                    p1.person_name || ' & ' || p2.person_name as combo,
                    COUNT(t1.asin) as review_count_total
                FROM dw.bridge_movie_actor t1
                JOIN dw.bridge_movie_actor t2 ON t1.asin = t2.asin AND t1.person_id < t2.person_id
                JOIN dw.dim_person p1 ON t1.person_id = p1.person_id
                JOIN dw.dim_person p2 ON t2.person_id = p2.person_id
                {filter_sql}
                WHERE p1.cleaned_name NOT IN %s AND p2.cleaned_name NOT IN %s
                GROUP BY p1.person_name, p2.person_name
                ORDER BY review_count_total DESC
                LIMIT %s
            """
            params = [blacklist, blacklist]
            if genre:
                params.insert(0, genre) # 插入到黑名单前面以匹配 SQL
            params.append(limit)

        elif size == 3:
            sql = f"""
                SELECT 
                    p1.person_name || ', ' || p2.person_name || ' & ' || p3.person_name as combo,
                    COUNT(t1.asin) as review_count_total
                FROM dw.bridge_movie_actor t1
                JOIN dw.bridge_movie_actor t2 ON t1.asin = t2.asin AND t1.person_id < t2.person_id
                JOIN dw.bridge_movie_actor t3 ON t1.asin = t3.asin AND t2.person_id < t3.person_id
                JOIN dw.dim_person p1 ON t1.person_id = p1.person_id
                JOIN dw.dim_person p2 ON t2.person_id = p2.person_id
                JOIN dw.dim_person p3 ON t3.person_id = p3.person_id
                {filter_sql}
                WHERE p1.cleaned_name NOT IN %s AND p2.cleaned_name NOT IN %s AND p3.cleaned_name NOT IN %s
                GROUP BY p1.person_name, p2.person_name, p3.person_name
                ORDER BY review_count_total DESC
                LIMIT %s
            """
            params = [blacklist, blacklist, blacklist]
            if genre:
                params.insert(0, genre)
            params.append(limit)
        else:
            return []
        
        # SQL 里的 %s 顺序需要和 params 严格对应
        # 修正 genre 参数位置
        if genre:
            sql = sql.replace("AND g.genre_name = %s", "")
            sql = sql.replace("WHERE", "WHERE g.genre_name = %s AND")
        
        return PGService._execute_query(sql, tuple(params))

    # --- 3.1 电影血缘详情 ---
    @staticmethod
    def query_movie_lineage(movie_id):
        # 1. 获取主信息
        movie_sql = "SELECT asin as id, title, release_year as year FROM dw.fact_movie WHERE asin = %s"
        movie_info = PGService._execute_query(movie_sql, (movie_id,))
        
        # 2. 获取来源列表
        source_sql = """
            SELECT source_asin as source_id, source_platform, 'Raw Data' as title_on_page
            FROM dw.rel_movie_source 
            WHERE main_asin = %s
        """
        source_info = PGService._execute_query(source_sql, (movie_id,))

        if not movie_info:
            return None

        return {
            "merged_movie": movie_info[0],
            "source_nodes": source_info if source_info else [],
            "etl_rules_applied": ["Title Similarity > 0.9", "Year Match"]
        }

    # --- 3.2 溯源总览统计 ---
    @staticmethod
    def query_etl_summary():
        sql = """
            SELECT 
                (SELECT COUNT(*) FROM ods.movie_raw) as total_raw_records,
                (SELECT COUNT(*) FROM ods.movie_raw WHERE title IS NULL) as non_movie_filtered,
                (SELECT COUNT(*) FROM dw.fact_movie) as final_movie_count
        """
        # 注意：这里仅返回基础统计，哈利波特的具体统计可单独写 SQL 或硬编码示例
        res = PGService._execute_query(sql)
        data = res[0] if res else {}
        # 补充示例数据以匹配接口文档
        data['harry_potter_stats'] = {"total_versions": 56, "merged_pages": 120}
        return data

    # --- 4.1 系统日志 (分页) ---
    @staticmethod
    def query_system_logs(page=1, size=20):
        offset = (page - 1) * size
        try:
            # 假设日志表存在
            sql = "SELECT * FROM system_logs ORDER BY created_at DESC LIMIT %s OFFSET %s"
            return PGService._execute_query(sql, (size, offset))
        except:
            # 如果尚未建表，返回模拟数据以免报错
            return [{
                "id": 1, 
                "query_type": "collaborations", 
                "params": "{type: actor_actor}",
                "execution_time_pg": 500,
                "timestamp": "2023-10-25 14:30:00"
            }]
目前有些查询写的过于简单，不符合api文档要求（因为有14万数据，所以精细数据我都要page和pagesize参数，还有我要给前端swagger文档，记得给query_api写对应的注释