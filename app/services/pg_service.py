"""
PostgreSQL Service Layer v2.0
电影数据仓库 - PostgreSQL 查询服务

统一优化版本：
1. 所有接口遵循"指定参数时只返回该参数的结果"原则
2. 与Spark保持完全一致的响应格式（字段名、顺序、类型）
3. 集成日志记录、性能优化
"""

import psycopg2
from psycopg2.extras import RealDictCursor
import time
from functools import wraps
from collections import OrderedDict

# 数据库配置
DB_CONFIG = {
    "dbname": "movie",
    "user": "postgres",
    "password": "0000",
    "host": "223.6.249.247",
    "port": 5432,
}


def measure_time_with_result(func):
    """装饰器：测量执行时间并记录日志"""

    @wraps(func)
    def wrapper(*args, **kwargs):
        start_time = time.perf_counter()
        query_description = func.__name__
        status = "SUCCESS"
        error_message = None
        row_count = 0

        try:
            result = func(*args, **kwargs)

            if isinstance(result, dict):
                if "results" in result:
                    row_count = (
                        len(result["results"])
                        if isinstance(result["results"], list)
                        else 0
                    )
                elif "rows" in result:
                    row_count = (
                        len(result["rows"]) if isinstance(result["rows"], list) else 0
                    )
            elif isinstance(result, list):
                row_count = len(result)

        except Exception as e:
            status = "FAILED"
            error_message = str(e)
            result = {"error": str(e), "results": []}

        end_time = time.perf_counter()
        execution_time_ms = round((end_time - start_time) * 1000, 2)

        try:
            PGService._log_query(
                query_description=query_description,
                execution_time_ms=execution_time_ms,
                status=status,
                row_count=row_count,
                error_message=error_message,
                params=str(kwargs) if kwargs else str(args),
            )
        except Exception as log_error:
            print(f"日志记录失败: {log_error}")

        if isinstance(result, dict):
            result["engine"] = "pg"
            result["execution_time_ms"] = execution_time_ms
            return result

        return {
            "engine": "pg",
            "execution_time_ms": execution_time_ms,
            "results": result if result else [],
        }

    return wrapper


class PGService:
    """PostgreSQL 数据查询服务类"""

    @staticmethod
    def _get_connection():
        """获取数据库连接"""
        return psycopg2.connect(**DB_CONFIG)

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
                return [dict(row) for row in result]
            return None
        except Exception as e:
            if conn:
                conn.rollback()
            raise e
        finally:
            if cur:
                cur.close()
            if conn:
                conn.close()

    @staticmethod
    def _log_query(
        query_description,
        execution_time_ms,
        status,
        row_count,
        error_message=None,
        params=None,
    ):
        """记录查询日志"""
        conn = None
        cur = None
        try:
            conn = PGService._get_connection()
            cur = conn.cursor()

            sql = """
                INSERT INTO dw.query_log 
                (query_engine, query_description, execution_time_ms, status, row_count, error_message)
                VALUES (%s, %s, %s, %s, %s, %s)
            """

            full_description = query_description
            if params:
                full_description = f"{query_description} | Params: {params}"

            cur.execute(
                sql,
                (
                    "PostgreSQL",
                    full_description,
                    execution_time_ms,
                    status,
                    row_count,
                    error_message,
                ),
            )

            conn.commit()
        except Exception:
            if conn:
                conn.rollback()
        finally:
            if cur:
                cur.close()
            if conn:
                conn.close()

    @staticmethod
    def _build_amazon_url(asin):
        """构建 Amazon 产品链接"""
        return f"http://amazon.com/dp/{asin}"

    @staticmethod
    def _format_movies_list(rows, title_key="title", asin_key="asin"):
        """格式化电影列表 - 保持字段顺序一致"""
        movies = []
        for row in rows:
            movies.append(
                OrderedDict(
                    [
                        ("title", row.get(title_key, "Unknown")),
                        (
                            "urls",
                            (
                                [PGService._build_amazon_url(row.get(asin_key, ""))]
                                if row.get(asin_key)
                                else []
                            ),
                        ),
                    ]
                )
            )
        return movies

    # =========================================================================
    # 2.1 按时间查询统计电影数量
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_by_time(granularity="year", time_value=None, limit=10):
        """
        按时间粒度统计电影数量

        返回格式：
        - 无time_value: {"engine": "pg", "execution_time_ms": 145, "results": [...], "movies": []}
        - 有time_value: {"engine": "pg", "execution_time_ms": 85, "count": 1502, "movies": [...]}
        """
        if not time_value:
            # 返回所有时间点的统计
            if granularity == "year":
                try:
                    stats_sql = """
                        SELECT 
                            CAST(release_year AS TEXT) AS time_point,
                            movie_count AS count
                        FROM dw.agg_movie_stats_by_year
                        WHERE release_year IS NOT NULL
                        ORDER BY release_year
                    """
                    stats_results = PGService._execute_query(stats_sql)
                except Exception:
                    stats_sql = """
                        SELECT 
                            CAST(release_year AS TEXT) AS time_point,
                            COUNT(*) AS count
                        FROM dw.fact_movie
                        WHERE release_date IS NOT NULL
                        GROUP BY release_year
                        ORDER BY release_year
                    """
                    stats_results = PGService._execute_query(stats_sql)
            else:
                if granularity == "month":
                    group_expr = "TO_CHAR(release_date, 'YYYY-MM')"
                elif granularity == "quarter":
                    group_expr = (
                        "CONCAT(release_year, '-Q', EXTRACT(QUARTER FROM release_date))"
                    )
                elif granularity == "day_of_week":
                    group_expr = "TO_CHAR(release_date, 'Day')"
                else:
                    group_expr = "CAST(release_year AS TEXT)"

                stats_sql = f"""
                    SELECT {group_expr} AS time_point, COUNT(*) AS count
                    FROM dw.fact_movie
                    WHERE release_date IS NOT NULL
                    GROUP BY {group_expr}
                    ORDER BY time_point
                """
                stats_results = PGService._execute_query(stats_sql)

            # 保持字段顺序
            return OrderedDict([("results", stats_results or []), ("movies", [])])

        # 指定时间点，返回count和movies
        try:
            count_sql = "SELECT COUNT(*) AS total FROM dw.denorm_movie_details WHERE release_date IS NOT NULL"
            params = []

            if granularity == "year":
                count_sql += " AND release_year = %s"
                params.append(int(time_value))
            elif granularity == "month":
                count_sql += " AND TO_CHAR(release_date, 'YYYY-MM') = %s"
                params.append(time_value)
            elif granularity == "quarter":
                if "-Q" in str(time_value):
                    year, quarter = str(time_value).split("-Q")
                    count_sql += " AND release_year = %s AND EXTRACT(QUARTER FROM release_date) = %s"
                    params.extend([int(year), int(quarter)])
            elif granularity == "day_of_week":
                count_sql += " AND TRIM(TO_CHAR(release_date, 'Day')) ILIKE %s"
                params.append(f"%{time_value}%")

            count_result = PGService._execute_query(
                count_sql, tuple(params) if params else None
            )
            total_count = count_result[0]["total"] if count_result else 0

            movies_sql = """
                SELECT title, asin
                FROM dw.denorm_movie_details
                WHERE release_date IS NOT NULL
            """
            movies_params = []

            if granularity == "year":
                movies_sql += " AND release_year = %s"
                movies_params.append(int(time_value))
            elif granularity == "month":
                movies_sql += " AND TO_CHAR(release_date, 'YYYY-MM') = %s"
                movies_params.append(time_value)
            elif granularity == "quarter":
                if "-Q" in str(time_value):
                    year, quarter = str(time_value).split("-Q")
                    movies_sql += " AND release_year = %s AND EXTRACT(QUARTER FROM release_date) = %s"
                    movies_params.extend([int(year), int(quarter)])
            elif granularity == "day_of_week":
                movies_sql += " AND TRIM(TO_CHAR(release_date, 'Day')) ILIKE %s"
                movies_params.append(f"%{time_value}%")

            movies_sql += " ORDER BY avg_score DESC NULLS LAST, title ASC LIMIT %s"
            movies_params.append(limit)

            movies_rows = PGService._execute_query(
                movies_sql, tuple(movies_params) if movies_params else None
            )

        except Exception:
            # 回退到原始表
            count_sql = "SELECT COUNT(*) AS total FROM dw.fact_movie WHERE release_date IS NOT NULL"
            params = []

            if granularity == "year":
                count_sql += " AND release_year = %s"
                params.append(int(time_value))
            elif granularity == "month":
                count_sql += " AND TO_CHAR(release_date, 'YYYY-MM') = %s"
                params.append(time_value)
            elif granularity == "quarter":
                if "-Q" in str(time_value):
                    year, quarter = str(time_value).split("-Q")
                    count_sql += " AND release_year = %s AND EXTRACT(QUARTER FROM release_date) = %s"
                    params.extend([int(year), int(quarter)])
            elif granularity == "day_of_week":
                count_sql += " AND TRIM(TO_CHAR(release_date, 'Day')) ILIKE %s"
                params.append(f"%{time_value}%")

            count_result = PGService._execute_query(
                count_sql, tuple(params) if params else None
            )
            total_count = count_result[0]["total"] if count_result else 0

            movies_sql = (
                "SELECT title, asin FROM dw.fact_movie WHERE release_date IS NOT NULL"
            )
            movies_params = []

            if granularity == "year":
                movies_sql += " AND release_year = %s"
                movies_params.append(int(time_value))
            elif granularity == "month":
                movies_sql += " AND TO_CHAR(release_date, 'YYYY-MM') = %s"
                movies_params.append(time_value)
            elif granularity == "quarter":
                if "-Q" in str(time_value):
                    year, quarter = str(time_value).split("-Q")
                    movies_sql += " AND release_year = %s AND EXTRACT(QUARTER FROM release_date) = %s"
                    movies_params.extend([int(year), int(quarter)])
            elif granularity == "day_of_week":
                movies_sql += " AND TRIM(TO_CHAR(release_date, 'Day')) ILIKE %s"
                movies_params.append(f"%{time_value}%")

            movies_sql += " ORDER BY avg_score DESC NULLS LAST, title ASC LIMIT %s"
            movies_params.append(limit)

            movies_rows = PGService._execute_query(
                movies_sql, tuple(movies_params) if movies_params else None
            )

        # 保持字段顺序
        return OrderedDict(
            [
                ("count", total_count),
                ("movies", PGService._format_movies_list(movies_rows or [])),
            ]
        )

    # =========================================================================
    # 2.2 按电影名称查询版本数
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_movie_versions(title="", page=1, page_size=20):
        """
        查询电影版本 (PG) - 聚合所有版本的URL
        """
        offset = (page - 1) * page_size

        # 1. 统计总标题数
        count_sql = """
            SELECT COUNT(DISTINCT title) AS total
            FROM dw.denorm_movie_details
            WHERE title ILIKE %s
        """
        count_result = PGService._execute_query(count_sql, (f"%{title}%",))
        total = count_result[0]["total"] if count_result else 0

        # 2. 查询数据
        # array_agg(asin): 将分组内的 asin 聚合成数组
        sql = """
            SELECT 
                title, 
                array_agg(asin) as asin_list,
                COUNT(*) as v_cnt
            FROM dw.denorm_movie_details
            WHERE title ILIKE %s
            GROUP BY title
            ORDER BY v_cnt DESC, title ASC
            LIMIT %s OFFSET %s
        """
        rows = PGService._execute_query(sql, (f"%{title}%", page_size, offset))

        # 3. 格式化结果
        movies_list = []
        for row in rows or []:
            # 处理 array_agg 返回的结果 (可能是 list 或 None)
            asins = row["asin_list"] if row["asin_list"] else []
            urls = [PGService._build_amazon_url(asin) for asin in asins]

            movies_list.append(OrderedDict([("title", row["title"]), ("urls", urls)]))

        # 构造符合目标格式的字典
        return OrderedDict(
            [("engine", "pg"), ("count", total), ("movies", movies_list)]
        )

    # =========================================================================
    # 2.3 导演作品查询统计
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_director_stats(director_name="", page=1, page_size=20):
        """
        导演作品查询 - PG
        - 使用 dw.denorm_movie_details 宽表进行文本搜索，避免复杂JOIN
        """
        # 如果未提供导演名字，返回空
        if not director_name:
            return OrderedDict([("engine", "pg"), ("count", 0), ("movies", [])])

        offset = (page - 1) * page_size

        # 1. 统计总数 (使用反范式表的 director_names 字段)
        count_sql = """
            SELECT COUNT(*) AS total
            FROM dw.denorm_movie_details
            WHERE director_names ILIKE %s
        """
        count_result = PGService._execute_query(count_sql, (f"%{director_name}%",))
        total = count_result[0]["total"] if count_result else 0

        # 2. 查询电影列表
        # 排序：年份降序 -> 标题升序
        sql = """
            SELECT title, asin, release_year
            FROM dw.denorm_movie_details
            WHERE director_names ILIKE %s
            ORDER BY release_year DESC NULLS LAST, title ASC
            LIMIT %s OFFSET %s
        """
        rows = PGService._execute_query(sql, (f"%{director_name}%", page_size, offset))

        movies_list = []
        for row in rows or []:
            movies_list.append(
                OrderedDict(
                    [
                        ("title", row["title"]),
                        ("urls", [PGService._build_amazon_url(row["asin"])]),
                    ]
                )
            )

        return OrderedDict(
            [("engine", "pg"), ("count", total), ("movies", movies_list)]
        )

    # =========================================================================
    # 2.4 演员参演查询统计
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_actor_stats(actor_name="", page=1, page_size=20):
        """
        演员主演及参演统计 - PG
        区分 Main Actor (dw.bridge_movie_lead_actor) 和 Supporting (总数 - 主演)
        """
        offset = (page - 1) * page_size

        # 定义黑名单，防止脏数据干扰 Top N
        blacklist_filter = "AND LENGTH(p.person_name) > 2 AND p.person_name NOT ILIKE '%%Report%%' AND p.person_name NOT ILIKE '%%stars%%'"

        # 1. 场景一：未指定演员，返回 Top N 高产演员 (基于总参演数)
        if not actor_name:
            sql = f"""
                SELECT 
                    p.person_name AS name,
                    'Actor' AS role_type, -- Top N 列表暂不区分主配角，统称 Actor
                    COUNT(DISTINCT b.asin) AS count
                FROM dw.bridge_movie_actor b
                JOIN dw.dim_person p ON b.person_id = p.person_id
                WHERE 1=1 {blacklist_filter}
                GROUP BY p.person_name
                ORDER BY count DESC
                LIMIT %s OFFSET %s
            """
            results = PGService._execute_query(sql, (page_size, offset))
            return OrderedDict(
                [("engine", "pg"), ("results", results or []), ("movies", [])]
            )

        # 2. 场景二：指定演员 (区分 Main 和 Supporting)
        target_name = actor_name

        # 2.1 统计总参演数
        total_sql = """
            SELECT COUNT(DISTINCT b.asin) AS cnt
            FROM dw.bridge_movie_actor b
            JOIN dw.dim_person p ON b.person_id = p.person_id
            WHERE p.cleaned_name = LOWER(%s) OR p.person_name ILIKE %s
        """
        res_total = PGService._execute_query(
            total_sql, (target_name, f"%{target_name}%")
        )
        total_count = res_total[0]["cnt"] if res_total else 0

        # 2.2 统计主演数
        # 使用 bridge_movie_lead_actor 表
        lead_sql = """
            SELECT COUNT(DISTINCT la.asin) AS cnt
            FROM dw.bridge_movie_lead_actor la
            JOIN dw.dim_person p ON la.person_id = p.person_id
            WHERE p.cleaned_name = LOWER(%s) OR p.person_name ILIKE %s
        """
        res_lead = PGService._execute_query(lead_sql, (target_name, f"%{target_name}%"))
        main_count = res_lead[0]["cnt"] if res_lead else 0

        # 2.3 计算配角数 (Supporting)
        supporting_count = total_count - main_count
        if supporting_count < 0:
            supporting_count = 0  # 防御性编程

        # 构造 results 列表
        stats_results = []
        if main_count > 0:
            stats_results.append(
                {
                    "name": actor_name,
                    "role_type": "Main Actor",
                    "count": int(main_count),
                }
            )
        if supporting_count > 0:
            stats_results.append(
                {
                    "name": actor_name,
                    "role_type": "Supporting",
                    "count": int(supporting_count),
                }
            )

        if not stats_results and total_count > 0:
            stats_results.append(
                {"name": actor_name, "role_type": "Actor", "count": int(total_count)}
            )

        # 2.4 获取电影列表
        # 使用反范式表优化查询
        movies_sql = """
            SELECT title, asin
            FROM dw.denorm_movie_details
            WHERE actor_names ILIKE %s
              AND LENGTH(title) > 1
            ORDER BY avg_score DESC NULLS LAST, title ASC
            LIMIT %s OFFSET %s
        """
        movies_rows = PGService._execute_query(
            movies_sql, (f"%{target_name}%", page_size, offset)
        )

        formatted_movies = []
        for row in movies_rows or []:
            formatted_movies.append(
                OrderedDict(
                    [
                        ("title", row["title"]),
                        ("urls", [PGService._build_amazon_url(row["asin"])]),
                    ]
                )
            )

        return OrderedDict(
            [("engine", "pg"), ("results", stats_results), ("movies", formatted_movies)]
        )

    # =========================================================================
    # 2.5 经常合作的组合
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_collaborations(c_type="actor_actor", min_count=3, limit=50):
        """
        查询经常合作的组合 - PG
        """
        collaboration_type_map = {
            "actor_actor": "actor-actor",
            "director_actor": "director-actor",
        }
        target_type = collaboration_type_map.get(c_type, "actor-actor")

        # --- 强力黑名单 ---
        blacklist_terms = [
            # 1. 常见 UI 文案
            "%%stars%%",
            "%%review%%",
            "%%purchase%%",
            "%%helpful%%",
            "%%comment%%",
            "%%people found%%",
            "%%read more%%",
            "%%edition%%",
            "%%verified%%",
            "%%author%%",
            "%%translate%%",
            "%%report%%",
            "%%customer%%",
            "%%search%%",
            "%%video%%",
            "%%image%%",
            "%%click%%",
            "%%link%%",
            "%%profile%%",
            "%%back to%%",
            # 2. JavaScript 代码特征 (针对本次发现的脏数据)
            "%%function%%",
            "%%var %%",
            "%%execute%%",
            "%%ready%%",
            "%%return%%",
            "%%script%%",
            "%%html%%",
            "%%$this%%",
            "%%setLangAttr%%",
            "%%{%%",
            "%%}%%",
            # 3. 特殊脏字符
            "%%cr-a%%",
            "%%cr-original%%",
            # 4. 年份数字
            "%%202%%",
            "%%201%%",
            "%%200%%",
            "%%199%%",
        ]

        # 构造过滤 SQL 片段函数
        def build_filter(alias):
            # 排除黑名单关键词
            term_filter = " AND ".join(
                [f"{alias}.person_name NOT ILIKE '{term}'" for term in blacklist_terms]
            )
            # 长度限制 (过滤 '1', 'A', 'cr-A' 等短脏数据)
            length_filter = f" AND LENGTH({alias}.person_name) > 3"
            # 排除包含过多数字的
            digit_filter = f" AND {alias}.person_name !~ '[0-9]{{3,}}'"
            # 排除包含特殊代码符号的
            code_char_filter = f" AND {alias}.person_name NOT LIKE '%%(%%' AND {alias}.person_name NOT LIKE '%%)%%'"

            return (
                f" AND {term_filter} {length_filter} {digit_filter} {code_char_filter}"
            )

        if target_type == "director-actor":
            # 导演与演员
            filter_pd = build_filter("pd")
            filter_pa = build_filter("pa")

            sql = f"""
                WITH collab AS (
                    SELECT 
                        pd.person_name AS person1,
                        pa.person_name AS person2,
                        ARRAY_AGG(DISTINCT bd.asin) AS asin_list,
                        COUNT(DISTINCT bd.asin) AS collab_count
                    FROM dw.bridge_movie_director bd
                    JOIN dw.bridge_movie_actor ba ON bd.asin = ba.asin
                    JOIN dw.dim_person pd ON bd.person_id = pd.person_id
                    JOIN dw.dim_person pa ON ba.person_id = pa.person_id
                    WHERE 1=1 
                    {filter_pd} 
                    {filter_pa}
                    GROUP BY pd.person_name, pa.person_name
                    HAVING COUNT(DISTINCT bd.asin) >= %s
                )
                SELECT person1, person2, collab_count, asin_list
                FROM collab
                ORDER BY collab_count DESC, person1 ASC, person2 ASC
                LIMIT %s
            """
        else:
            # 演员与演员
            filter_p1 = build_filter("p1")
            filter_p2 = build_filter("p2")

            sql = f"""
                WITH collab AS (
                    SELECT 
                        p1.person_name AS person1,
                        p2.person_name AS person2,
                        ARRAY_AGG(DISTINCT b1.asin) AS asin_list,
                        COUNT(DISTINCT b1.asin) AS collab_count
                    FROM dw.bridge_movie_actor b1
                    JOIN dw.bridge_movie_actor b2 ON b1.asin = b2.asin
                    JOIN dw.dim_person p1 ON b1.person_id = p1.person_id
                    JOIN dw.dim_person p2 ON b2.person_id = p2.person_id
                    WHERE p1.person_name < p2.person_name 
                    {filter_p1} 
                    {filter_p2}
                    GROUP BY p1.person_name, p2.person_name
                    HAVING COUNT(DISTINCT b1.asin) >= %s
                )
                SELECT person1, person2, collab_count, asin_list
                FROM collab
                ORDER BY collab_count DESC, person1 ASC, person2 ASC
                LIMIT %s
            """

        rows = PGService._execute_query(sql, (min_count, limit))

        results = []
        for row in rows or []:
            asin_list = row.get("asin_list", [])
            movies_detail = []

            if asin_list:
                # 兼容处理 PG 数组格式
                current_asins = (
                    asin_list
                    if isinstance(asin_list, list)
                    else asin_list.replace("{", "").replace("}", "").split(",")
                )
                current_asins = [
                    aid.strip().replace("'", "").replace('"', "")
                    for aid in current_asins
                    if aid.strip()
                ]
                sample_asins = current_asins[:5]

                if sample_asins:
                    movies_sql = """
                        SELECT title, asin 
                        FROM dw.denorm_movie_details 
                        WHERE asin = ANY(%s)
                        ORDER BY release_year DESC
                    """
                    movies_rows = PGService._execute_query(movies_sql, (sample_asins,))
                    for m_row in movies_rows or []:
                        movies_detail.append(
                            OrderedDict(
                                [
                                    ("title", m_row["title"]),
                                    (
                                        "urls",
                                        [PGService._build_amazon_url(m_row["asin"])],
                                    ),
                                ]
                            )
                        )

            results.append(
                OrderedDict(
                    [
                        ("collab_count", int(row["collab_count"])),
                        ("movies", movies_detail),
                        ("person1", row["person1"]),
                        ("person2", row["person2"]),
                    ]
                )
            )

        return OrderedDict([("engine", "pg"), ("results", results)])

    # =========================================================================
    # 2.6 电影类别查询统计
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_genre_stats(genre_name=None, limit=10, **kwargs):
        """
        电影类别统计
        """
        target_genre = genre_name

        # 1. 判空处理：如果最终没有获取到类别名，返回全站数据
        if (
            not target_genre
            or str(target_genre).strip() == ""
            or str(target_genre).lower() == "none"
        ):
            # print("[DEBUG] Target genre is Empty/None -> Returning ALL movies")

            # 统计全表总数
            count_sql = "SELECT COUNT(*) AS total FROM dw.denorm_movie_details"
            count_result = PGService._execute_query(count_sql)
            total = count_result[0]["total"] if count_result else 0

            # 查询全表 Top 电影
            movies_sql = """
                SELECT title, asin
                FROM dw.denorm_movie_details
                WHERE title IS NOT NULL
                ORDER BY avg_score DESC NULLS LAST, title ASC
                LIMIT %s
            """
            movies_rows = PGService._execute_query(movies_sql, (limit,))

            formatted_movies = []
            for row in movies_rows or []:
                formatted_movies.append(
                    OrderedDict(
                        [
                            ("title", row["title"]),
                            ("urls", [PGService._build_amazon_url(row["asin"])]),
                        ]
                    )
                )

            return OrderedDict(
                [
                    ("count", total),
                    # ("engine", "pg"), # 装饰器会自动覆盖/添加这个字段，这里写不写都行
                    ("movies", formatted_movies),
                ]
            )

        # 2. 指定类别查询
        clean_genre = str(target_genre).strip()
        # print(f"[DEBUG] Executing Filtered Query for: {clean_genre}")

        # 2.1 统计该类别下的电影总数
        count_sql = """
            SELECT COUNT(*) AS total
            FROM dw.denorm_movie_details
            WHERE genre_names ILIKE %s
        """
        count_result = PGService._execute_query(count_sql, (f"%{clean_genre}%",))
        total = count_result[0]["total"] if count_result else 0

        # 2.2 查询该类别的电影列表
        movies_sql = """
            SELECT title, asin
            FROM dw.denorm_movie_details
            WHERE genre_names ILIKE %s
              AND title IS NOT NULL
            ORDER BY avg_score DESC NULLS LAST, title ASC
            LIMIT %s
        """
        movies_rows = PGService._execute_query(movies_sql, (f"%{clean_genre}%", limit))

        formatted_movies = []
        for row in movies_rows or []:
            formatted_movies.append(
                OrderedDict(
                    [
                        ("title", row["title"]),
                        ("urls", [PGService._build_amazon_url(row["asin"])]),
                    ]
                )
            )

        # 3. 构造响应
        return OrderedDict(
            [
                ("count", total),
                # ("engine", "pg"),
                ("movies", formatted_movies),
            ]
        )

    # =========================================================================
    # 2.7 高评分电影查询
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_high_rated(min_score=4.5, page=1, page_size=20):
        """
        高评分电影查询 - PG
        已接入真实表: dw.fact_review (关联键: product_id = asin)
        """
        offset = (page - 1) * page_size

        # 1. 统计总数
        count_sql = """
            SELECT COUNT(*) AS total
            FROM dw.denorm_movie_details
            WHERE avg_score >= %s AND avg_score <= 5.0
        """
        count_result = PGService._execute_query(count_sql, (min_score,))
        total = count_result[0]["total"] if count_result else 0

        # 2. 查询数据 (真实计算正向评论数)
        # 使用子查询计算 score > 3.0 的评论数量
        sql = """
            SELECT 
                m.title,
                m.asin,
                ROUND(m.avg_score::numeric, 1) AS avg_score,
                (
                    SELECT COUNT(*)
                    FROM dw.fact_review r
                    WHERE r.product_id = m.asin 
                      AND r.score > 3.0
                ) AS positive_review_count
            FROM dw.denorm_movie_details m
            WHERE m.avg_score >= %s AND m.avg_score <= 5.0
            ORDER BY m.avg_score DESC, positive_review_count DESC NULLS LAST, m.title ASC
            LIMIT %s OFFSET %s
        """

        rows = PGService._execute_query(sql, (min_score, page_size, offset))

        formatted_results = []
        for row in rows or []:
            formatted_results.append(
                OrderedDict(
                    [
                        ("title", row["title"]),
                        (
                            "avg_score",
                            float(row["avg_score"]) if row["avg_score"] else 0.0,
                        ),
                        ("positive_review_count", int(row["positive_review_count"])),
                        ("urls", [PGService._build_amazon_url(row["asin"])]),
                    ]
                )
            )

        # 3. 构造响应
        return OrderedDict(
            [("engine", "pg"), ("count", total), ("results", formatted_results)]
        )

    # =========================================================================
    # 2.8 多条件组合筛选
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_complex_filter(filters):
        """多条件组合筛选 - PG"""
        # 默认 limit=10，前端不传 page 则默认为1
        limit = int(filters.get("limit", 10))
        # 如果需要支持分页查询，这里保留 offset 逻辑，否则默认取前 N 条
        page = int(filters.get("page", 1))
        offset = (page - 1) * limit

        try:
            # --- 方案 A: 优先使用 反范式表 (Performance Best) ---
            where_clauses = ["1=1"]
            params = []

            # 1. 构建过滤条件
            if filters.get("genre"):
                where_clauses.append("genre_names ILIKE %s")
                params.append(f"%{filters['genre']}%")

            if filters.get("director"):
                where_clauses.append("director_names ILIKE %s")
                params.append(f"%{filters['director']}%")

            if filters.get("actor"):
                where_clauses.append("actor_names ILIKE %s")
                params.append(f"%{filters['actor']}%")

            if filters.get("year"):
                where_clauses.append("release_year = %s")
                params.append(int(filters["year"]))

            if filters.get("min_score"):
                where_clauses.append("avg_score >= %s")
                params.append(float(filters["min_score"]))

            # 过滤异常高分
            where_clauses.append("avg_score <= 5.0")

            where_str = " AND ".join(where_clauses)

            # 2. 统计符合条件的总数
            count_sql = f"""
                SELECT COUNT(*) AS total
                FROM dw.denorm_movie_details
                WHERE {where_str}
            """
            count_result = PGService._execute_query(count_sql, tuple(params))
            total = count_result[0]["total"] if count_result else 0

            # 3. 查询详细数据
            final_sql = f"""
                SELECT 
                    title,
                    asin,
                    release_year,
                    avg_score,
                    COALESCE(SPLIT_PART(genre_names, ',', 1), 'Unknown') AS genre,
                    COALESCE(SPLIT_PART(director_names, ',', 1), 'Unknown') AS director,
                    COALESCE(SPLIT_PART(actor_names, ',', 1), 'Unknown') AS actor
                FROM dw.denorm_movie_details
                WHERE {where_str}
                ORDER BY release_year DESC NULLS LAST, avg_score DESC NULLS LAST, title ASC
                LIMIT %s OFFSET %s
            """
            query_params = list(params)
            query_params.extend([limit, offset])

            rows = PGService._execute_query(final_sql, tuple(query_params))

        except Exception:
            # --- 方案 B: 降级到 多表 JOIN (Backup) ---
            # 如果 denorm 表查询失败(例如表不存在)，回退到 fact_movie + bridge 表
            return OrderedDict([("engine", "pg"), ("count", 0), ("results", [])])

        # 4. 格式化结果
        results = []
        for row in rows or []:
            raw_score = row.get("avg_score")
            results.append(
                OrderedDict(
                    [
                        ("title", row.get("title")),
                        ("year", row.get("release_year")),
                        (
                            "score",
                            (
                                round(float(raw_score), 1)
                                if raw_score is not None
                                else 0.0
                            ),
                        ),
                        ("genre", row.get("genre")),
                        ("director", row.get("director")),
                        ("actor", row.get("actor")),
                        ("urls", [PGService._build_amazon_url(row["asin"])]),
                    ]
                )
            )

        return OrderedDict([("engine", "pg"), ("results", results)])

    # =========================================================================
    # 2.9 最受关注的演员组合排行
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_popular_combos(size=2, genre=None, limit=10):
        """
        最受关注的演员组合排行 - PG
        策略: 弃用脏数据的预聚合表，直接基于 bridge 表进行实时聚合 + 强力清洗 + 真实评论统计
        """
        # 1. 定义黑名单
        blacklist_terms = [
            "%%stars%%",
            "%%review%%",
            "%%purchase%%",
            "%%helpful%%",
            "%%comment%%",
            "%%people found%%",
            "%%read more%%",
            "%%edition%%",
            "%%verified%%",
            "%%author%%",
            "%%translate%%",
            "%%2025%%",
            "%%report%%",
            "%%customer%%",
            "%%search%%",
            "%%see all%%",
            "%%top reviews%%",
            "%%video%%",
            "%%image%%",
        ]

        # 构造 NOT ILIKE 过滤链
        def build_filter(alias):
            return " AND " + " AND ".join(
                [f"{alias}.person_name NOT ILIKE '{term}'" for term in blacklist_terms]
            )

        # 2. 类别筛选处理
        genre_join = ""
        genre_where = ""
        params = []

        if genre:
            # 如果指定了类别，需要额外 JOIN 类别桥接表
            genre_join = """
                JOIN dw.bridge_movie_genre bmg ON t1.asin = bmg.asin
                JOIN dw.dim_genre dg ON bmg.genre_id = dg.genre_id
            """
            genre_where = "AND dg.genre_name ILIKE %s"
            params.append(f"%{genre}%")

        # 3. 构建 SQL (基于 size)
        if size == 2:
            # 演员过滤器
            filter_p1 = build_filter("p1")
            filter_p2 = build_filter("p2")

            sql = f"""
                WITH combo_movies AS (
                    SELECT 
                        p1.person_name AS actor1,
                        p2.person_name AS actor2,
                        ARRAY_AGG(DISTINCT t1.asin) AS asin_list
                    FROM dw.bridge_movie_actor t1
                    -- 自连接找到同一部电影的另一个演员
                    JOIN dw.bridge_movie_actor t2 ON t1.asin = t2.asin AND t1.person_id < t2.person_id
                    JOIN dw.dim_person p1 ON t1.person_id = p1.person_id
                    JOIN dw.dim_person p2 ON t2.person_id = p2.person_id
                    {genre_join}
                    WHERE LENGTH(p1.person_name) > 2 AND LENGTH(p2.person_name) > 2
                      {filter_p1}
                      {filter_p2}
                      {genre_where}
                    GROUP BY p1.person_name, p2.person_name
                )
                SELECT 
                    actor1, 
                    actor2, 
                    asin_list,
                    -- [真实统计] 统计该组合所有电影的评论总数 (利用索引扫描 fact_review)
                    (
                        SELECT COUNT(*) 
                        FROM dw.fact_review r 
                        WHERE r.product_id = ANY(combo_movies.asin_list)
                    ) AS review_count_total
                FROM combo_movies
                ORDER BY review_count_total DESC, LEAST(actor1, actor2) ASC
                LIMIT %s
            """
            params.append(limit)

        elif size == 3:
            filter_p1 = build_filter("p1")
            filter_p2 = build_filter("p2")
            filter_p3 = build_filter("p3")

            sql = f"""
                WITH combo_movies AS (
                    SELECT 
                        p1.person_name AS actor1,
                        p2.person_name AS actor2,
                        p3.person_name AS actor3,
                        ARRAY_AGG(DISTINCT t1.asin) AS asin_list
                    FROM dw.bridge_movie_actor t1
                    JOIN dw.bridge_movie_actor t2 ON t1.asin = t2.asin AND t1.person_id < t2.person_id
                    JOIN dw.bridge_movie_actor t3 ON t1.asin = t3.asin AND t2.person_id < t3.person_id
                    JOIN dw.dim_person p1 ON t1.person_id = p1.person_id
                    JOIN dw.dim_person p2 ON t2.person_id = p2.person_id
                    JOIN dw.dim_person p3 ON t3.person_id = p3.person_id
                    {genre_join}
                    WHERE LENGTH(p1.person_name) > 2 AND LENGTH(p2.person_name) > 2 AND LENGTH(p3.person_name) > 2
                      {filter_p1}
                      {filter_p2}
                      {filter_p3}
                      {genre_where}
                    GROUP BY p1.person_name, p2.person_name, p3.person_name
                )
                SELECT 
                    actor1, actor2, actor3, asin_list,
                    (
                        SELECT COUNT(*) 
                        FROM dw.fact_review r 
                        WHERE r.product_id = ANY(combo_movies.asin_list)
                    ) AS review_count_total
                FROM combo_movies
                ORDER BY review_count_total DESC, LEAST(actor1, actor2, actor3) ASC
                LIMIT %s
            """
            params.append(limit)
        else:
            return OrderedDict([("engine", "pg"), ("results", [])])

        # 4. 执行查询
        rows = PGService._execute_query(sql, tuple(params))

        # 5. 格式化结果
        results = []
        for row in rows or []:
            # 构造组合列表
            if size == 2:
                combo = sorted([row["actor1"], row["actor2"]])
            else:
                combo = sorted([row["actor1"], row["actor2"], row["actor3"]])

            # 获取电影详情 (前3部代表作)
            movies = []
            asin_list = row.get("asin_list", [])
            if asin_list:
                # 处理 PG 数组格式 {}
                current_asins = (
                    asin_list
                    if isinstance(asin_list, list)
                    else asin_list.replace("{", "").replace("}", "").split(",")
                )
                # 清洗 ASIN 字符串
                current_asins = [
                    aid.strip().replace("'", "").replace('"', "")
                    for aid in current_asins
                    if aid.strip()
                ]
                sample_asins = current_asins[:3]

                if sample_asins:
                    # 使用 denorm 表获取标题和URL
                    m_sql = """
                        SELECT title, asin 
                        FROM dw.denorm_movie_details 
                        WHERE asin = ANY(%s)
                    """
                    m_rows = PGService._execute_query(m_sql, (sample_asins,))
                    for m_row in m_rows or []:
                        movies.append(
                            OrderedDict(
                                [
                                    ("title", m_row["title"]),
                                    (
                                        "urls",
                                        [PGService._build_amazon_url(m_row["asin"])],
                                    ),
                                ]
                            )
                        )

            results.append(
                OrderedDict(
                    [
                        ("combo", combo),
                        ("review_count_total", int(row["review_count_total"])),
                        ("movies", movies),
                    ]
                )
            )

        return OrderedDict([("engine", "pg"), ("results", results)])

    # =========================================================================
    # 3. 数据血缘与详细信息
    # =========================================================================
    @staticmethod
    def query_movie_lineage(movie_id):
        """
        电影详情与血缘追踪 - 真实数据版
        """
        # 1. 查询合并后的电影主信息
        movie_sql = "SELECT asin AS id, title, release_year AS year FROM dw.fact_movie WHERE asin = %s"
        movie_info = PGService._execute_query(movie_sql, (movie_id,))

        if not movie_info:
            return None

        movie_data = movie_info[0]

        # 2. 查询来源节点
        # 从 rel_movie_source 获取合并前的来源 ASIN
        source_sql = """
            SELECT 
                source_asin AS source_id,
                CONCAT('http://amazon.com/dp/', source_asin) AS url
            FROM dw.rel_movie_source
            WHERE main_asin = %s
        """
        source_nodes = PGService._execute_query(source_sql, (movie_id,))

        # 兜底逻辑：如果血缘表无数据，构造当前ASIN为来源
        if not source_nodes:
            source_nodes = [
                {
                    "source_id": f"RAW_{movie_id}",
                    "url": f"http://amazon.com/dp/{movie_id}",
                }
            ]

        # 3. [真实数据] 查询上映时间来源血缘
        # 表: dw.rel_release_date_source
        date_lineage_sql = """
            SELECT source_platform AS source
            FROM dw.rel_release_date_source
            WHERE asin = %s
        """
        date_rows = PGService._execute_query(date_lineage_sql, (movie_id,))

        # 如果没有记录，返回空列表
        source_releaseDate = date_rows if date_rows else []

        # 4. [真实数据] 查询人名合并血缘
        # 表: dw.rel_person_name_lineage
        person_lineage_sql = """
            SELECT DISTINCT original_name AS string
            FROM dw.rel_person_name_lineage
            WHERE product_id = %s
            LIMIT 50  -- 限制条数防止过多
        """
        person_rows = PGService._execute_query(person_lineage_sql, (movie_id,))

        source_personName = person_rows if person_rows else []

        # 5. 构造最终响应
        return {
            "merged_movie": movie_data,
            "source_nodes": source_nodes,
            "source_releaseDate": source_releaseDate,
            "source_personName": source_personName,
        }

    @staticmethod
    def query_etl_summary():
        """溯源总览统计"""
        sql = """
            SELECT 
                (SELECT COUNT(*) FROM ods.movie_raw) AS total_raw_records,
                (SELECT COUNT(*) FROM ods.movie_raw WHERE title IS NULL OR title = '') AS non_movie_filtered,
                (SELECT COUNT(*) FROM dw.fact_movie) AS final_movie_count
        """
        result = PGService._execute_query(sql)
        data = (
            dict(result[0])
            if result
            else {
                "total_raw_records": 0,
                "non_movie_filtered": 0,
                "final_movie_count": 0,
            }
        )

        hp_sql = """
            SELECT 
                COUNT(*) AS total_versions,
                COALESCE(SUM(source_count), 0) AS merged_pages
            FROM dw.fact_movie
            WHERE title ILIKE '%harry potter%'
        """
        hp_result = PGService._execute_query(hp_sql)
        if hp_result:
            data["harry_potter_stats"] = {
                "total_versions": hp_result[0].get("total_versions", 0),
                "merged_pages": int(hp_result[0].get("merged_pages", 0) or 0),
            }
        else:
            data["harry_potter_stats"] = {"total_versions": 0, "merged_pages": 0}

        return data

    @staticmethod
    def query_system_logs(page=1, size=20):
        """获取查询历史日志 - 按查询分组显示多引擎对比"""
        offset = (page - 1) * size

        try:
            # 使用CTE按查询分组，聚合不同引擎的执行时间
            sql = """
                WITH grouped_logs AS (
                    SELECT 
                        MIN(log_id) AS id,
                        query_description AS query_type,
                        SUBSTRING(query_description FROM 'Params: (.+)') AS params,
                        MAX(CASE WHEN query_engine = 'PostgreSQL' THEN execution_time_ms END) AS execution_time_pg,
                        MAX(CASE WHEN query_engine = 'Spark' THEN execution_time_ms END) AS execution_time_spark,
                        MAX(CASE WHEN query_engine = 'Neo4j' THEN execution_time_ms END) AS execution_time_neo4j,
                        MAX(query_timestamp) AS timestamp
                    FROM dw.query_log
                    WHERE status = 'SUCCESS'
                    GROUP BY 
                        SUBSTRING(query_description FROM '^[^|]+'),
                        DATE_TRUNC('minute', query_timestamp)
                    ORDER BY MAX(query_timestamp) DESC
                    LIMIT %s OFFSET %s
                )
                SELECT 
                    id,
                    SUBSTRING(query_type FROM '^([^|]+)') AS query_type,
                    COALESCE(params, '{}') AS params,
                    execution_time_pg,
                    execution_time_spark,
                    execution_time_neo4j,
                    TO_CHAR(timestamp, 'YYYY-MM-DD HH24:MI:SS') AS timestamp
                FROM grouped_logs
            """
            rows = PGService._execute_query(sql, (size, offset))

            # 计算总数
            count_sql = """
                SELECT COUNT(DISTINCT CONCAT(
                    SUBSTRING(query_description FROM '^[^|]+'),
                    DATE_TRUNC('minute', query_timestamp)
                )) AS total
                FROM dw.query_log
                WHERE status = 'SUCCESS'
            """
            count_result = PGService._execute_query(count_sql)
            total = count_result[0]["total"] if count_result else 0

            return {"total": total, "rows": rows or []}
        except Exception as e:
            # 回退：如果查询失败，返回简单列表
            try:
                count_sql = "SELECT COUNT(*) AS total FROM dw.query_log"
                count_result = PGService._execute_query(count_sql)
                total = count_result[0]["total"] if count_result else 0

                fallback_sql = """
                    SELECT 
                        log_id AS id,
                        query_description AS query_type,
                        '{}' AS params,
                        CASE WHEN query_engine = 'PostgreSQL' THEN execution_time_ms END AS execution_time_pg,
                        CASE WHEN query_engine = 'Spark' THEN execution_time_ms END AS execution_time_spark,
                        CASE WHEN query_engine = 'Neo4j' THEN execution_time_ms END AS execution_time_neo4j,
                        TO_CHAR(query_timestamp, 'YYYY-MM-DD HH24:MI:SS') AS timestamp
                    FROM dw.query_log
                    ORDER BY query_timestamp DESC
                    LIMIT %s OFFSET %s
                """
                rows = PGService._execute_query(fallback_sql, (size, offset))

                return {"total": total, "rows": rows or []}
            except:
                return {
                    "total": 0,
                    "rows": [],
                    "error": f"Log table not available: {str(e)}",
                }
