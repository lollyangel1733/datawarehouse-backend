from flask import Blueprint, request, jsonify

# 引入之前定义的服务类（请确保文件存在）
from app.services.pg_service import PGService
from app.services.spark_service import SparkService
from app.services.neo4j_service import Neo4jService
import traceback

query_bp = Blueprint("query", __name__)

# --- 工具函数 ---


def get_service(engine_type):
    """根据 engine 参数返回对应的 Service 类"""
    engine_type = engine_type.lower()
    if engine_type == "spark":
        return SparkService
    elif engine_type == "neo4j":
        return Neo4jService
    else:
        return PGService  # 默认 PG


def build_response(data=None, message="success", code=200):
    """统一响应格式构造器"""
    return jsonify({"code": code, "message": message, "data": data})


def error_response(msg, code=500):
    """统一错误响应"""
    return jsonify({"code": code, "message": str(msg), "data": None})


@query_bp.route("/stats/movies-by-time", methods=["GET"])
def stats_by_time():
    """
    2.1 按时间统计电影数量
    ---
    parameters:
      - name: engine
        in: query
        type: string
        enum: ['pg', 'spark', 'neo4j']
        required: true
      - name: granularity
        in: query
        type: string
        enum: ['year', 'month', 'quarter']
        default: 'year'
      - name: time_value
        in: query
        type: string
        description: 指定时间点（如 2005、2005-07、2005-Q3）
      - name: limit
        in: query
        type: integer
        default: 10
        description: 返回电影明细条数
    """
    try:
        engine = request.args.get("engine", "pg")
        granularity = request.args.get("granularity", "year")
        time_value = request.args.get("time_value", None)  # 新增参数
        limit = int(request.args.get("limit", 10))  # 新增参数

        # 调用对应服务的业务逻辑
        service = get_service(engine)
        result_data = service.query_by_time(granularity, time_value, limit)

        return build_response(data=result_data)
    except Exception as e:
        print(traceback.format_exc())
        return error_response(f"查询失败: {str(e)}")


@query_bp.route("/stats/movie-versions", methods=["GET"])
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
        engine = request.args.get("engine", "pg")
        title = request.args.get("title", "")

        service = get_service(engine)
        result_data = service.query_movie_versions(title)

        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)


@query_bp.route("/stats/director-works", methods=["GET"])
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
        engine = request.args.get("engine", "pg")
        director_name = request.args.get("director_name", "")

        result_data = get_service(engine).query_director_stats(director_name)
        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)


@query_bp.route("/stats/actor-works", methods=["GET"])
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
        engine = request.args.get("engine", "pg")
        actor_name = request.args.get("actor_name", "")

        result_data = get_service(engine).query_actor_stats(actor_name)
        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)


@query_bp.route("/stats/collaborations", methods=["GET"])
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
        engine = request.args.get("engine", "pg")
        c_type = request.args.get("type", "actor_actor")
        min_count = int(request.args.get("min_count", 3))

        result_data = get_service(engine).query_collaborations(c_type, min_count)
        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)


@query_bp.route("/stats/genres", methods=["GET"])
def stats_genres():
    """
    2.6 电影类别统计
    ---
    tags:
      - Statistics
    parameters:
      - name: engine
        in: query
        type: string
        default: pg
      - name: genre_name
        in: query
        type: string
        description: 类别名称 (如 Documentary)
      - name: limit
        in: query
        type: integer
        default: 10
    """
    try:
        engine = request.args.get("engine", "pg")

        # 1. 获取参数 (同时兼容 genre 和 genre_name)
        genre = request.args.get("genre_name") or request.args.get("genre")
        limit = int(request.args.get("limit", 10))

        # 2. 将参数传给 Service
        # 必须把 genre 和 limit 传进去！！
        result_data = get_service(engine).query_genre_stats(
            genre_name=genre, limit=limit
        )

        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)


@query_bp.route("/stats/high-rated", methods=["GET"])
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
        engine = request.args.get("engine", "pg")
        min_score = float(request.args.get("min_score", 4.5))

        result_data = get_service(engine).query_high_rated(min_score)
        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)


# [新增补充] 2.8 组合筛选接口 (满足作业要求的"上述条件组合")
@query_bp.route("/stats/complex-filter", methods=["POST"])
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
        engine = req_json.get("engine", "pg")

        # 传递整个JSON给Service层处理
        result_data = get_service(engine).query_complex_filter(req_json)
        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)


@query_bp.route("/stats/popular-combos", methods=["GET"])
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
        engine = request.args.get("engine", "pg")
        size = int(request.args.get("size", 2))
        genre = request.args.get("genre", None)  # None 表示不限类别
        limit = int(request.args.get("limit", 10))

        # 调用 Service 对应方法
        result_data = get_service(engine).query_popular_combos(size, genre, limit)
        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)


# --- 3. 数据血缘与详细信息 ---


@query_bp.route("/lineage/movie/<movie_id>", methods=["GET"])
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


@query_bp.route("/lineage/summary", methods=["GET"])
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


@query_bp.route("/system/logs", methods=["GET"])
def system_logs():
    """
    4.1 获取查询历史日志
    """
    try:
        page = int(request.args.get("page", 1))
        size = int(request.args.get("size", 20))

        result_data = PGService.query_system_logs(page, size)
        return build_response(data=result_data)
    except Exception as e:
        return error_response(e)
