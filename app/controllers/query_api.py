"""
Query API Controller
电影数据仓库 - 查询接口控制器

该模块定义了所有的 RESTful API 接口，用于电影数据的统计分析和性能对比。
所有接口支持 pg/spark/neo4j 三种引擎的对比查询。
"""

from flask import Blueprint, request, jsonify
from app.services.pg_service import PGService
from app.services.spark_service import SparkService
from app.services.neo4j_service import Neo4jService
import traceback

query_bp = Blueprint('query', __name__)


# =============================================================================
# 工具函数
# =============================================================================

def get_service(engine_type):
    """
    根据 engine 参数返回对应的 Service 类
    
    Args:
        engine_type: 引擎类型 (pg/spark/neo4j)
    
    Returns:
        对应的 Service 类
    """
    engine_type = engine_type.lower() if engine_type else 'pg'
    if engine_type == 'spark':
        return SparkService
    elif engine_type == 'neo4j':
        return Neo4jService
    return PGService  # 默认 PostgreSQL


def build_response(data=None, message="success", code=200):
    """
    统一响应格式构造器
    
    Args:
        data: 业务数据
        message: 提示信息
        code: 业务状态码
    
    Returns:
        Flask JSON Response
    """
    return jsonify({
        "code": code,
        "message": message,
        "data": data
    })


def error_response(msg, code=500):
    """
    统一错误响应
    
    Args:
        msg: 错误信息
        code: 错误码
    
    Returns:
        Flask JSON Response
    """
    return jsonify({
        "code": code,
        "message": str(msg),
        "data": None
    })


# =============================================================================
# 2. 统计分析与性能对比接口
# =============================================================================

@query_bp.route('/stats/movies-by-time', methods=['GET'])
def stats_by_time():
    """
    2.1 按时间统计电影数量
    ---
    tags:
      - 统计分析接口
    summary: 按时间粒度统计电影发布数量
    description: |
      统计每年/每月/每季度/每周几的电影发布数量。
      支持指定时间点筛选，并返回对应的电影明细列表。
      
      **使用场景**: 
      - 分析电影发布趋势
      - 了解特定时间段的电影产出
    parameters:
      - name: engine
        in: query
        type: string
        enum: ['pg', 'spark', 'neo4j']
        required: true
        description: 查询引擎选择
      - name: granularity
        in: query
        type: string
        enum: ['year', 'month', 'quarter', 'day_of_week']
        default: 'year'
        description: |
          统计的时间粒度:
          - year: 按年统计
          - month: 按月统计 (格式: YYYY-MM)
          - quarter: 按季度统计 (格式: YYYY-Q1)
          - day_of_week: 按周几统计
      - name: time_value
        in: query
        type: string
        required: false
        description: |
          指定时间点筛选，格式取决于 granularity:
          - year: 2005
          - month: 2005-07
          - quarter: 2005-Q3
          - day_of_week: Tuesday
      - name: limit
        in: query
        type: integer
        default: 10
        description: 返回电影明细条数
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
              example: success
            data:
              type: object
              properties:
                engine:
                  type: string
                  example: pg
                execution_time_ms:
                  type: number
                  example: 145.32
                results:
                  type: array
                  items:
                    type: object
                    properties:
                      time_point:
                        type: string
                        example: "2005"
                      count:
                        type: integer
                        example: 1502
                movies:
                  type: array
                  items:
                    type: object
                    properties:
                      title:
                        type: string
                        example: "The Lord of the Rings: The Return of the King"
                      urls:
                        type: array
                        items:
                          type: string
                        example: ["http://amazon.com/dp/B001234"]
      500:
        description: 服务器错误
    """
    try:
        engine = request.args.get('engine', 'pg')
        granularity = request.args.get('granularity', 'year')
        time_value = request.args.get('time_value', None)
        limit = int(request.args.get('limit', 10))

        service = get_service(engine)
        result_data = service.query_by_time(granularity, time_value, limit)

        return build_response(data=result_data)
    except Exception as e:
        print(traceback.format_exc())
        return error_response(f"查询失败: {str(e)}")


@query_bp.route('/stats/movie-versions', methods=['GET'])
def stats_movie_versions():
    """
    2.2 按电影名称查询版本数
    ---
    tags:
      - 统计分析接口
    summary: 查询电影的版本数量
    description: |
      查询某部电影有多少个不同版本（DVD, Blu-ray, VHS 等）。
      支持模糊搜索和分页。
      
      **使用场景**:
      - 查看某电影的发行版本数量
      - 比较不同电影的版本丰富度
    parameters:
      - name: engine
        in: query
        type: string
        enum: ['pg', 'spark', 'neo4j']
        required: true
        description: 查询引擎选择
      - name: title
        in: query
        type: string
        required: false
        description: 电影名称模糊搜索，如 "Harry Potter"
      - name: page
        in: query
        type: integer
        default: 1
        description: 页码 (从 1 开始)
      - name: page_size
        in: query
        type: integer
        default: 20
        description: 每页条数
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
              example: success
            data:
              type: object
              properties:
                engine:
                  type: string
                  example: spark
                execution_time_ms:
                  type: number
                  example: 2500
                results:
                  type: array
                  items:
                    type: object
                    properties:
                      title:
                        type: string
                        example: "Harry Potter and the Sorcerer's Stone"
                      version_count:
                        type: integer
                        example: 12
                      urls:
                        type: array
                        items:
                          type: string
                total:
                  type: integer
                  example: 100
                page:
                  type: integer
                  example: 1
                page_size:
                  type: integer
                  example: 20
      500:
        description: 服务器错误
    """
    try:
        engine = request.args.get('engine', 'pg')
        title = request.args.get('title', '')
        page = int(request.args.get('page', 1))
        page_size = int(request.args.get('page_size', 20))

        service = get_service(engine)
        result_data = service.query_movie_versions(title, page, page_size)

        return build_response(data=result_data)
    except Exception as e:
        print(traceback.format_exc())
        return error_response(f"查询失败: {str(e)}")


@query_bp.route('/stats/director-works', methods=['GET'])
def stats_director_works():
    """
    2.3 导演作品统计
    ---
    tags:
      - 统计分析接口
    summary: 统计导演执导的电影数量
    description: |
      统计指定导演执导的电影数量，并返回电影列表。
      如果不指定导演名，则返回 Top N 高产导演排行。
      
      **使用场景**:
      - 查看某导演的作品数量
      - 获取高产导演排行榜
    parameters:
      - name: engine
        in: query
        type: string
        enum: ['pg', 'spark', 'neo4j']
        required: true
        description: 查询引擎选择
      - name: director_name
        in: query
        type: string
        required: false
        description: 导演名字，为空则返回 Top N 高产导演
      - name: page
        in: query
        type: integer
        default: 1
        description: 页码 (从 1 开始)
      - name: page_size
        in: query
        type: integer
        default: 20
        description: 每页条数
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
              example: success
            data:
              type: object
              properties:
                engine:
                  type: string
                  example: neo4j
                execution_time_ms:
                  type: number
                  example: 50
                results:
                  type: array
                  items:
                    type: object
                    properties:
                      name:
                        type: string
                        example: "Steven Spielberg"
                      movie_count:
                        type: integer
                        example: 45
                movies:
                  type: array
                  items:
                    type: object
                    properties:
                      title:
                        type: string
                        example: "Jurassic Park"
                      urls:
                        type: array
                        items:
                          type: string
      500:
        description: 服务器错误
    """
    try:
        engine = request.args.get('engine', 'pg')
        director_name = request.args.get('director_name', '')
        page = int(request.args.get('page', 1))
        page_size = int(request.args.get('page_size', 20))

        service = get_service(engine)
        result_data = service.query_director_stats(director_name, page, page_size)

        return build_response(data=result_data)
    except Exception as e:
        print(traceback.format_exc())
        return error_response(f"查询失败: {str(e)}")


@query_bp.route('/stats/actor-works', methods=['GET'])
def stats_actor_works():
    """
    2.4 演员参演统计
    ---
    tags:
      - 统计分析接口
    summary: 统计演员参演的电影数量
    description: |
      统计指定演员参演的电影数量，并返回电影列表。
      如果不指定演员名，则返回 Top N 高产演员排行。
      
      **使用场景**:
      - 查看某演员的参演作品
      - 获取高产演员排行榜
    parameters:
      - name: engine
        in: query
        type: string
        enum: ['pg', 'spark', 'neo4j']
        required: true
        description: 查询引擎选择
      - name: actor_name
        in: query
        type: string
        required: false
        description: 演员名字，为空则返回 Top N 高产演员
      - name: page
        in: query
        type: integer
        default: 1
        description: 页码 (从 1 开始)
      - name: page_size
        in: query
        type: integer
        default: 20
        description: 每页条数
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
              example: success
            data:
              type: object
              properties:
                engine:
                  type: string
                  example: pg
                execution_time_ms:
                  type: number
                  example: 120
                results:
                  type: array
                  items:
                    type: object
                    properties:
                      name:
                        type: string
                        example: "Tom Hanks"
                      role_type:
                        type: string
                        example: "Actor"
                      count:
                        type: integer
                        example: 30
                movies:
                  type: array
                  items:
                    type: object
                    properties:
                      title:
                        type: string
                        example: "Forrest Gump"
                      urls:
                        type: array
                        items:
                          type: string
      500:
        description: 服务器错误
    """
    try:
        engine = request.args.get('engine', 'pg')
        actor_name = request.args.get('actor_name', '')
        page = int(request.args.get('page', 1))
        page_size = int(request.args.get('page_size', 20))

        service = get_service(engine)
        result_data = service.query_actor_stats(actor_name, page, page_size)

        return build_response(data=result_data)
    except Exception as e:
        print(traceback.format_exc())
        return error_response(f"查询失败: {str(e)}")


@query_bp.route('/stats/collaborations', methods=['GET'])
def stats_collaborations():
    """
    2.5 经常合作的组合 (核心对比点)
    ---
    tags:
      - 统计分析接口
    summary: 查询经常合作的演员/导演组合
    description: |
      查询经常合作的 演员+导演 或 演员+演员 组合。
      这是图数据库的强项场景，预期 Neo4j 性能最佳。
      
      **使用场景**:
      - 发现黄金搭档
      - 分析合作关系网络
      
      **性能对比预期**:
      - Neo4j: 极快 (~50ms)
      - PostgreSQL: 中等 (~500ms)
      - Spark: 较慢 (~2000ms)
    parameters:
      - name: engine
        in: query
        type: string
        enum: ['pg', 'spark', 'neo4j']
        required: true
        description: 查询引擎选择
      - name: type
        in: query
        type: string
        enum: ['actor_actor', 'director_actor']
        default: 'actor_actor'
        description: |
          合作类型:
          - actor_actor: 演员之间的合作
          - director_actor: 导演与演员的合作
      - name: min_count
        in: query
        type: integer
        default: 3
        description: 最少合作次数阈值
      - name: limit
        in: query
        type: integer
        default: 50
        description: 返回条数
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
              example: success
            data:
              type: object
              properties:
                engine:
                  type: string
                  example: neo4j
                execution_time_ms:
                  type: number
                  example: 35
                results:
                  type: array
                  items:
                    type: object
                    properties:
                      person1:
                        type: string
                        example: "Johnny Depp"
                      person2:
                        type: string
                        example: "Tim Burton"
                      collab_count:
                        type: integer
                        example: 8
                      movies:
                        type: array
                        items:
                          type: object
                          properties:
                            title:
                              type: string
                            urls:
                              type: array
                              items:
                                type: string
      500:
        description: 服务器错误
    """
    try:
        engine = request.args.get('engine', 'pg')
        c_type = request.args.get('type', 'actor_actor')
        min_count = int(request.args.get('min_count', 3))
        limit = int(request.args.get('limit', 50))

        service = get_service(engine)
        result_data = service.query_collaborations(c_type, min_count, limit)

        return build_response(data=result_data)
    except Exception as e:
        print(traceback.format_exc())
        return error_response(f"查询失败: {str(e)}")


@query_bp.route('/stats/genres', methods=['GET'])
def stats_genres():
    """
    2.6 电影类别统计
    ---
    tags:
      - 统计分析接口
    summary: 统计各电影类别的数量分布
    description: |
      统计各类别（Action, Comedy, Drama 等）的电影数量。
      支持指定类别获取该类别的电影列表。
      
      **使用场景**:
      - 了解电影库的类别分布
      - 获取特定类别的热门电影
    parameters:
      - name: engine
        in: query
        type: string
        enum: ['pg', 'spark', 'neo4j']
        required: true
        description: 查询引擎选择
      - name: genre_name
        in: query
        type: string
        required: false
        description: 指定类别名称 (可选，用于获取该类别电影)
      - name: limit
        in: query
        type: integer
        default: 10
        description: 电影明细返回条数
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
              example: success
            data:
              type: object
              properties:
                engine:
                  type: string
                  example: pg
                execution_time_ms:
                  type: number
                  example: 80
                results:
                  type: array
                  items:
                    type: object
                    properties:
                      genre:
                        type: string
                        example: "Action"
                      count:
                        type: integer
                        example: 15000
                movies:
                  type: array
                  items:
                    type: object
                    properties:
                      title:
                        type: string
                        example: "Mad Max: Fury Road"
                      urls:
                        type: array
                        items:
                          type: string
      500:
        description: 服务器错误
    """
    try:
        engine = request.args.get('engine', 'pg')
        genre_name = request.args.get('genre_name', None)
        limit = int(request.args.get('limit', 10))

        service = get_service(engine)
        result_data = service.query_genre_stats(genre_name, limit)

        return build_response(data=result_data)
    except Exception as e:
        print(traceback.format_exc())
        return error_response(f"查询失败: {str(e)}")


@query_bp.route('/stats/high-rated', methods=['GET'])
def stats_high_rated():
    """
    2.7 高评分电影查询
    ---
    tags:
      - 统计分析接口
    summary: 查询高评分电影
    description: |
      查询评分高于指定阈值的电影列表。
      支持分页浏览。
      
      **评分规则**:
      - 评分范围: 0.0 ~ 5.0
      - 精度: 一位小数
      
      **使用场景**:
      - 发现高质量电影
      - 构建推荐榜单
    parameters:
      - name: engine
        in: query
        type: string
        enum: ['pg', 'spark', 'neo4j']
        required: true
        description: 查询引擎选择
      - name: min_score
        in: query
        type: number
        default: 4.5
        description: 最低评分阈值 (0.0-5.0，一位小数)
      - name: page
        in: query
        type: integer
        default: 1
        description: 页码 (从 1 开始)
      - name: page_size
        in: query
        type: integer
        default: 20
        description: 每页条数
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
              example: success
            data:
              type: object
              properties:
                engine:
                  type: string
                  example: spark
                execution_time_ms:
                  type: number
                  example: 3100
                results:
                  type: array
                  items:
                    type: object
                    properties:
                      title:
                        type: string
                        example: "The Shawshank Redemption"
                      avg_score:
                        type: number
                        example: 4.9
                      review_count:
                        type: integer
                        example: 5000
                      urls:
                        type: array
                        items:
                          type: string
                total:
                  type: integer
                  example: 500
                page:
                  type: integer
                  example: 1
                page_size:
                  type: integer
                  example: 20
      500:
        description: 服务器错误
    """
    try:
        engine = request.args.get('engine', 'pg')
        min_score = float(request.args.get('min_score', 4.5))
        page = int(request.args.get('page', 1))
        page_size = int(request.args.get('page_size', 20))

        service = get_service(engine)
        result_data = service.query_high_rated(min_score, page, page_size)

        return build_response(data=result_data)
    except Exception as e:
        print(traceback.format_exc())
        return error_response(f"查询失败: {str(e)}")


@query_bp.route('/stats/complex-filter', methods=['POST'])
def stats_complex_filter():
    """
    2.8 多条件组合筛选
    ---
    tags:
      - 统计分析接口
    summary: 多条件组合筛选电影
    description: |
      允许用户同时输入年份、类别、评分、导演等条件进行筛选。
      支持分页浏览结果。
      
      **使用场景**:
      - 精确查找特定条件的电影
      - 多维度数据分析
      
      **注意**: 这是 POST 请求，参数通过 JSON Body 传递
    consumes:
      - application/json
    parameters:
      - name: body
        in: body
        required: true
        schema:
          type: object
          required:
            - engine
          properties:
            engine:
              type: string
              enum: ['pg', 'spark', 'neo4j']
              description: 查询引擎选择
            year:
              type: integer
              description: 年份筛选
              example: 2005
            genre:
              type: string
              description: 类别筛选
              example: "Action"
            min_score:
              type: number
              description: 最低评分
              example: 4.0
            director:
              type: string
              description: 导演名筛选
              example: "Steven Spielberg"
            page:
              type: integer
              default: 1
              description: 页码
            limit:
              type: integer
              default: 20
              description: 每页条数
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
              example: success
            data:
              type: object
              properties:
                engine:
                  type: string
                  example: pg
                execution_time_ms:
                  type: number
                  example: 120
                results:
                  type: array
                  items:
                    type: object
                    properties:
                      title:
                        type: string
                        example: "War of the Worlds"
                      year:
                        type: integer
                        example: 2005
                      score:
                        type: number
                        example: 4.2
                      genre:
                        type: string
                        example: "Action"
                      director:
                        type: string
                        example: "Steven Spielberg"
                      urls:
                        type: array
                        items:
                          type: string
                total:
                  type: integer
                  example: 50
                page:
                  type: integer
                  example: 1
                limit:
                  type: integer
                  example: 20
      400:
        description: 参数错误
      500:
        description: 服务器错误
    """
    try:
        req_json = request.json or {}
        engine = req_json.get('engine', 'pg')

        service = get_service(engine)
        result_data = service.query_complex_filter(req_json)

        return build_response(data=result_data)
    except Exception as e:
        print(traceback.format_exc())
        return error_response(f"查询失败: {str(e)}")


@query_bp.route('/stats/popular-combos', methods=['GET'])
def stats_popular_combos():
    """
    2.9 最受关注的演员组合排行
    ---
    tags:
      - 统计分析接口
    summary: 查询最受关注的演员组合排行
    description: |
      基于合作电影数量，查询最热门的演员组合（2人组或3人组）。
      可按电影类别筛选。
      
      **使用场景**:
      - 发现热门演员组合
      - 分析特定类别的明星阵容
    parameters:
      - name: engine
        in: query
        type: string
        enum: ['pg', 'spark', 'neo4j']
        required: true
        description: 查询引擎选择
      - name: size
        in: query
        type: integer
        enum: [2, 3]
        required: true
        description: 组合人数 (2人组或3人组)
      - name: genre
        in: query
        type: string
        required: false
        description: 限定电影类别 (可选)
      - name: limit
        in: query
        type: integer
        default: 10
        description: 返回条数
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
              example: success
            data:
              type: object
              properties:
                engine:
                  type: string
                  example: neo4j
                execution_time_ms:
                  type: number
                  example: 80
                results:
                  type: array
                  items:
                    type: object
                    properties:
                      combo:
                        type: array
                        items:
                          type: string
                        example: ["Actor A", "Actor B"]
                      review_count_total:
                        type: integer
                        example: 25000
                      movies:
                        type: array
                        items:
                          type: object
                          properties:
                            title:
                              type: string
                            urls:
                              type: array
                              items:
                                type: string
      500:
        description: 服务器错误
    """
    try:
        engine = request.args.get('engine', 'pg')
        size = int(request.args.get('size', 2))
        genre = request.args.get('genre', None)
        limit = int(request.args.get('limit', 10))

        service = get_service(engine)
        result_data = service.query_popular_combos(size, genre, limit)

        return build_response(data=result_data)
    except Exception as e:
        print(traceback.format_exc())
        return error_response(f"查询失败: {str(e)}")


# =============================================================================
# 3. 数据血缘与详细信息
# =============================================================================

@query_bp.route('/lineage/movie/<movie_id>', methods=['GET'])
def lineage_movie_detail(movie_id):
    """
    3.1 电影详情与血缘追踪
    ---
    tags:
      - 数据血缘接口
    summary: 获取电影详情及其数据血缘
    description: |
      展示某部具体电影的详细信息，以及其合并前的来源数据。
      前端可用于展示"血缘树"图表。
      
      **注意**: 此接口仅使用 PostgreSQL，不需要对比其他引擎
    parameters:
      - name: movie_id
        in: path
        type: string
        required: true
        description: 电影 ASIN (唯一标识)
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
              example: success
            data:
              type: object
              properties:
                merged_movie:
                  type: object
                  properties:
                    id:
                      type: string
                      example: "M1001"
                    title:
                      type: string
                      example: "Harry Potter and the Sorcerer's Stone"
                    year:
                      type: integer
                      example: 2001
                source_nodes:
                  type: array
                  items:
                    type: object
                    properties:
                      source_id:
                        type: string
                      url:
                        type: string
                      format:
                        type: string
                      title_on_page:
                        type: string
                etl_rules_applied:
                  type: array
                  items:
                    type: string
                  example: ["Title Similarity > 0.9", "Director Match"]
      404:
        description: 电影不存在
      500:
        description: 服务器错误
    """
    try:
        result_data = PGService.query_movie_lineage(movie_id)
        if result_data is None:
            return error_response(f"电影 {movie_id} 不存在", 404)
        return build_response(data=result_data)
    except Exception as e:
        print(traceback.format_exc())
        return error_response(f"查询失败: {str(e)}")


@query_bp.route('/lineage/summary', methods=['GET'])
def lineage_summary():
    """
    3.2 溯源总览统计
    ---
    tags:
      - 数据血缘接口
    summary: 获取 ETL 处理的总览统计
    description: |
      回答项目要求中的核心问题:
      - 原始数据总量
      - 过滤了多少非电影数据
      - 最终电影数量
      - 哈利波特系列的合并统计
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
              example: success
            data:
              type: object
              properties:
                total_raw_records:
                  type: integer
                  example: 253059
                  description: 原始记录总数
                non_movie_filtered:
                  type: integer
                  example: 45000
                  description: 过滤的非电影记录数
                final_movie_count:
                  type: integer
                  example: 150000
                  description: 最终电影数量
                harry_potter_stats:
                  type: object
                  properties:
                    total_versions:
                      type: integer
                      example: 56
                    merged_pages:
                      type: integer
                      example: 120
      500:
        description: 服务器错误
    """
    try:
        result_data = PGService.query_etl_summary()
        return build_response(data=result_data)
    except Exception as e:
        print(traceback.format_exc())
        return error_response(f"查询失败: {str(e)}")


# =============================================================================
# 4. 系统日志
# =============================================================================

@query_bp.route('/system/logs', methods=['GET'])
def system_logs():
    """
    4.1 获取查询历史日志
    ---
    tags:
      - 系统管理接口
    summary: 获取历史查询日志
    description: |
      记录历史的查询内容和执行性能。
      前端用于展示查询日志表格和性能对比分析。
    parameters:
      - name: page
        in: query
        type: integer
        default: 1
        description: 页码
      - name: size
        in: query
        type: integer
        default: 20
        description: 每页数量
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
              example: success
            data:
              type: object
              properties:
                total:
                  type: integer
                  example: 105
                rows:
                  type: array
                  items:
                    type: object
                    properties:
                      id:
                        type: integer
                      query_type:
                        type: string
                        example: "collaborations"
                      params:
                        type: string
                        example: "{type: actor_actor}"
                      execution_time_pg:
                        type: integer
                        example: 500
                      execution_time_spark:
                        type: integer
                        example: 2000
                      execution_time_neo4j:
                        type: integer
                        example: 50
                      timestamp:
                        type: string
                        example: "2023-10-25 14:30:00"
      500:
        description: 服务器错误
    """
    try:
        page = int(request.args.get('page', 1))
        size = int(request.args.get('size', 20))

        result_data = PGService.query_system_logs(page, size)
        return build_response(data=result_data)
    except Exception as e:
        print(traceback.format_exc())
        return error_response(f"查询失败: {str(e)}")


# =============================================================================
# 健康检查接口
# =============================================================================

@query_bp.route('/health', methods=['GET'])
def health_check():
    """
    健康检查接口
    ---
    tags:
      - 系统管理接口
    summary: 服务健康检查
    description: 用于监控服务是否正常运行
    responses:
      200:
        description: 服务正常
        schema:
          type: object
          properties:
            code:
              type: integer
              example: 200
            message:
              type: string
              example: "Service is healthy"
            data:
              type: object
              properties:
                status:
                  type: string
                  example: "ok"
    """
    return build_response(data={"status": "ok"}, message="Service is healthy")