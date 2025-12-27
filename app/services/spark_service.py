"""
Spark Service Layer v2.0
电影数据仓库 - Spark SQL 查询服务

统一优化版本：
1. 所有接口遵循"指定参数时只返回该参数的结果"原则
2. 与PostgreSQL保持完全一致的响应格式（字段名、顺序、类型）
3. 集成日志记录
"""

import time
import os
from functools import wraps
from collections import OrderedDict
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, year, date_format, quarter

# =========================================================================
# 环境初始化与缓存配置
# =========================================================================


def get_spark_session():
    """获取 Spark 会话 (包含针对 Windows 环境的防崩溃修复 + 缓存优化)"""

    warehouse_dir = os.path.join(os.getcwd(), "spark-warehouse")
    if not os.path.exists(warehouse_dir):
        try:
            os.makedirs(warehouse_dir)
        except:
            pass

    os.environ["HADOOP_HOME"] = "C:\\hadoop"

    spark = (
        SparkSession.builder.appName("MovieWarehouse_API")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.ui.showConsoleProgress", "false")
        .config(
            "spark.sql.warehouse.dir", f"file:///{warehouse_dir.replace(os.sep, '/')}"
        )
        .config("spark.sql.catalogImplementation", "in-memory")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        spark.sql("SELECT 1 FROM fact_movie LIMIT 1").collect()
    except:
        try:
            print(" [Spark] 正在初始化数据视图...")
            parquet_path = "C:/data/movies.parquet"
            if not os.path.exists(parquet_path):
                parquet_path = "C:/data/movies.csv"

            if parquet_path.endswith(".csv"):
                df = spark.read.option("header", True).csv(parquet_path)
            else:
                df = spark.read.parquet(parquet_path)

            renames = {
                "product_id": "asin",
                "rating": "avg_score",
                "time": "release_date",
                "review_count": "source_count",
            }
            for old, new in renames.items():
                if old in df.columns:
                    df = df.withColumnRenamed(old, new)

            if "avg_score" in df.columns:
                df = df.withColumn("avg_score", col("avg_score").cast("float"))
            if "source_count" in df.columns:
                df = df.withColumn("source_count", col("source_count").cast("int"))

            if "release_year" not in df.columns and "release_date" in df.columns:
                df = df.withColumn("release_date_dt", to_date(col("release_date")))
                df = df.withColumn("release_year", year(col("release_date_dt")))

            df.createOrReplaceTempView("fact_movie")

            print(" [Spark] 正在将数据加载到内存缓存 (Cache)...")
            spark.sql("CACHE TABLE fact_movie")
            row_count = spark.sql("SELECT COUNT(*) FROM fact_movie").collect()[0][0]
            print(f" [Spark] 缓存完毕! 共加载 {row_count} 条数据。")

        except Exception as e:
            print(f" [Spark] 数据加载失败: {e}")

    # 2. 初始化评论表 (fact_review)

    try:
        spark.sql("SELECT 1 FROM fact_review LIMIT 1").collect()
    except:
        try:
            print(" [Spark] 正在初始化评论数据 (fact_review)...")
            review_path = "C:/data/reviews.parquet"

            if os.path.exists(review_path):
                # 读取 Parquet
                df_r = spark.read.parquet(review_path)

                # 确保字段类型正确 (Parquet自带schema，但强转一下更安全)
                # 列名已经是 product_id 和 score，不需要重命名
                if "score" in df_r.columns:
                    df_r = df_r.withColumn("score", col("score").cast("float"))

                df_r.createOrReplaceTempView("fact_review")

                print(" [Spark] 正在缓存评论表 (可能需要几秒钟)...")
                spark.sql("CACHE TABLE fact_review")
                count_r = spark.sql("SELECT COUNT(*) FROM fact_review").collect()[0][0]
                print(f" [Spark] 评论表加载完毕! 共 {count_r} 条。")
            else:
                print(f" [Spark] 警告: 找不到 {review_path}，评论相关查询将不可用。")

        except Exception as e:
            print(f" [Spark] 评论数据加载失败: {e}")
    return spark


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
            print(f" Spark执行出错: {e}")
            status = "FAILED"
            error_message = str(e)
            result = {"error": str(e), "results": []}

        end_time = time.perf_counter()
        execution_time_ms = round((end_time - start_time) * 1000, 2)

        try:
            SparkService._log_query(
                query_description=query_description,
                execution_time_ms=execution_time_ms,
                status=status,
                row_count=row_count,
                error_message=error_message,
            )
        except Exception as log_error:
            print(f"日志记录失败: {log_error}")

        if isinstance(result, dict):
            result["engine"] = "spark"
            result["execution_time_ms"] = execution_time_ms
            return result

        return {
            "engine": "spark",
            "execution_time_ms": execution_time_ms,
            "results": result if result else [],
        }

    return wrapper


class SparkService:
    """Spark SQL 数据查询服务类"""

    @staticmethod
    def _execute_query(query):
        """通用查询执行器"""
        spark = get_spark_session()
        try:
            df = spark.sql(query)
            return [row.asDict() for row in df.limit(1000).collect()]
        except Exception as e:
            print(f" [Spark SQL Error]: {e}")
            print(f"   Query: {query}")
            return []

    @staticmethod
    def _execute_scalar(query):
        """执行返回单值的查询"""
        spark = get_spark_session()
        try:
            row = spark.sql(query).first()
            return row[0] if row else 0
        except Exception:
            return 0

    @staticmethod
    def _log_query(
        query_description, execution_time_ms, status, row_count, error_message=None
    ):
        """记录查询日志 (Spark版本)"""
        log_entry = {
            "engine": "Spark",
            "description": query_description,
            "execution_time_ms": execution_time_ms,
            "status": status,
            "row_count": row_count,
            "error": error_message,
        }
        print(f" [Spark Log] {log_entry}")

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
                                [SparkService._build_amazon_url(row.get(asin_key, ""))]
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
        - 无time_value: {"engine": "spark", "execution_time_ms": 145, "results": [...], "movies": []}
        - 有time_value: {"engine": "spark", "execution_time_ms": 85, "count": 1502, "movies": [...]}
        """
        # 确定时间分组表达式
        if granularity == "month":
            group_expr = "date_format(to_date(release_date), 'yyyy-MM')"
        elif granularity == "quarter":
            group_expr = "concat(year(to_date(release_date)), '-Q', quarter(to_date(release_date)))"
        elif granularity == "day_of_week":
            group_expr = "date_format(to_date(release_date), 'EEEE')"
        else:  # year
            group_expr = "CAST(year(to_date(release_date)) AS STRING)"

        if not time_value:
            # 场景1：不指定时间点，返回所有时间点的统计
            stats_sql = f"""
                SELECT {group_expr} AS time_point, COUNT(*) AS count
                FROM fact_movie
                WHERE release_date IS NOT NULL
                GROUP BY {group_expr}
                ORDER BY time_point
            """
            stats_results = SparkService._execute_query(stats_sql)

            return OrderedDict([("results", stats_results or []), ("movies", [])])

        # 场景2：指定时间点，只返回count和movies
        where_clauses = ["release_date IS NOT NULL"]

        if granularity == "year":
            where_clauses.append(f"year(to_date(release_date)) = {int(time_value)}")
        elif granularity == "month":
            where_clauses.append(
                f"date_format(to_date(release_date), 'yyyy-MM') = '{time_value}'"
            )
        elif granularity == "quarter":
            if "-Q" in str(time_value):
                year_val, quarter_val = str(time_value).split("-Q")
                where_clauses.append(
                    f"year(to_date(release_date)) = {year_val} AND quarter(to_date(release_date)) = {quarter_val}"
                )
        elif granularity == "day_of_week":
            where_clauses.append(
                f"date_format(to_date(release_date), 'EEEE') ILIKE '%{time_value}%'"
            )

        where_str = " AND ".join(where_clauses)

        count_sql = f"SELECT COUNT(*) AS total FROM fact_movie WHERE {where_str}"
        total_count = SparkService._execute_scalar(count_sql)

        movies_sql = f"""
            SELECT title, asin
            FROM fact_movie
            WHERE {where_str}
            ORDER BY avg_score DESC NULLS LAST, title ASC
            LIMIT {limit}
        """
        movies_rows = SparkService._execute_query(movies_sql)

        return OrderedDict(
            [
                ("count", total_count),
                ("movies", SparkService._format_movies_list(movies_rows or [])),
            ]
        )

    # =========================================================================
    # 2.2 按电影名称查询版本数
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_movie_versions(title="", page=1, page_size=20):
        """
        查询电影版本 (Spark) - 聚合所有版本的URL
        """
        safe_title = title.replace("'", "")
        # Spark SQL通常需要获取前N页数据后在内存切片
        limit_needed = page * page_size
        offset = (page - 1) * page_size

        # 1. 统计总标题数 (用于分页)
        count_sql = f"""
            SELECT COUNT(DISTINCT title) AS total
            FROM fact_movie
            WHERE title ILIKE '%{safe_title}%'
        """
        total = SparkService._execute_scalar(count_sql)

        # 2. 查询数据 (按标题聚合 ASIN)
        sql = f"""
            SELECT 
                title,
                collect_set(asin) as asin_list,
                count(asin) as v_cnt
            FROM fact_movie
            WHERE title ILIKE '%{safe_title}%'
            GROUP BY title
            ORDER BY v_cnt DESC, title ASC
            LIMIT {limit_needed} 
        """

        all_rows = SparkService._execute_query(sql)

        # 3. 内存切片
        paged_rows = all_rows[offset:limit_needed]

        movies_list = []
        for row in paged_rows:
            # 将 ASIN 列表转换为 URL 列表
            asins = row["asin_list"] if row["asin_list"] else []
            urls = [SparkService._build_amazon_url(asin) for asin in asins]

            movies_list.append(OrderedDict([("title", row["title"]), ("urls", urls)]))

        # 构造符合目标格式的字典
        return OrderedDict(
            [("engine", "spark"), ("count", total), ("movies", movies_list)]
        )

    # =========================================================================
    # 2.3 导演作品查询统计
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_director_stats(director_name="", page=1, page_size=20):
        """
        导演作品查询 - Spark
        - 严格返回 movies 列表格式
        """
        # 如果未提供导演名字，因格式限制无法返回导演排行，返回空
        if not director_name:
            return OrderedDict([("engine", "spark"), ("count", 0), ("movies", [])])

        safe_name = director_name.replace("'", "")
        offset = (page - 1) * page_size
        limit_needed = offset + page_size

        # 1. 统计该导演的电影总数
        count_sql = f"""
            SELECT COUNT(*) as total
            FROM fact_movie
            WHERE directors ILIKE '%{safe_name}%'
        """
        total = SparkService._execute_scalar(count_sql)

        # 2. 查询电影列表 (按年份降序，同一年按标题升序)
        sql = f"""
            SELECT title, asin, release_year
            FROM fact_movie
            WHERE directors ILIKE '%{safe_name}%'
            ORDER BY release_year DESC NULLS LAST, title ASC
            LIMIT {limit_needed}
        """

        all_rows = SparkService._execute_query(sql)
        paged_rows = all_rows[offset:limit_needed]

        movies_list = []
        for row in paged_rows:
            movies_list.append(
                OrderedDict(
                    [
                        ("title", row["title"]),
                        ("urls", [SparkService._build_amazon_url(row.get("asin", ""))]),
                    ]
                )
            )

        return OrderedDict(
            [("engine", "spark"), ("count", total), ("movies", movies_list)]
        )

    # =========================================================================
    # 2.4 演员参演查询统计
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_actor_stats(actor_name="", page=1, page_size=20):
        """
        演员参演统计 - Spark
        区分 Main Actor (列表首位) 和 Supporting
        """
        safe_name = actor_name.replace("'", "")
        offset = (page - 1) * page_size

        # 清洗表达式: 去除 [' ']
        clean_expr = "trim(regexp_replace(a, \"[\\['\\]]\", ''))"

        # 1. 场景一：未指定演员，返回 Top N (基于总数)
        if not actor_name:
            # 增加简单过滤
            sql = f"""
                SELECT {clean_expr} as name, 'Actor' as role_type, COUNT(*) as count
                FROM fact_movie
                LATERAL VIEW explode(split(actors, ',')) t AS a
                WHERE length({clean_expr}) > 3
                  AND {clean_expr} NOT LIKE '%Report%'
                GROUP BY {clean_expr}
                ORDER BY count DESC
                LIMIT {page_size}
            """
            results = SparkService._execute_query(sql) if page == 1 else []

            return OrderedDict(
                [("engine", "spark"), ("results", results), ("movies", [])]
            )

        # 2. 场景二：指定演员
        first_actor_expr = (
            "trim(regexp_replace(split(actors, ',')[0], \"[\\['\\]]\", ''))"
        )

        # 2.1 一次性统计 Main 和 Total
        count_sql = f"""
            SELECT 
                COUNT(*) as total_cnt,
                SUM(CASE WHEN {first_actor_expr} ILIKE '%{safe_name}%' THEN 1 ELSE 0 END) as main_cnt
            FROM fact_movie
            WHERE actors ILIKE '%{safe_name}%'
        """
        row = SparkService._execute_query(count_sql)[0]
        total_count = int(row["total_cnt"]) if row["total_cnt"] else 0
        main_count = int(row["main_cnt"]) if row["main_cnt"] else 0
        supporting_count = total_count - main_count

        # 构造 results
        stats_results = []
        if main_count > 0:
            stats_results.append(
                {"name": actor_name, "role_type": "Main Actor", "count": main_count}
            )
        if supporting_count > 0:
            stats_results.append(
                {
                    "name": actor_name,
                    "role_type": "Supporting",
                    "count": supporting_count,
                }
            )

        # 2.2 获取电影列表
        limit_needed = offset + page_size
        movies_sql = f"""
            SELECT title, asin
            FROM fact_movie
            WHERE actors ILIKE '%{safe_name}%'
              AND length(title) > 1
            ORDER BY avg_score DESC NULLS LAST, title ASC
            LIMIT {limit_needed}
        """

        all_movies = SparkService._execute_query(movies_sql)
        paged_movies = all_movies[offset:limit_needed]

        formatted_movies = []
        for row in paged_movies:
            formatted_movies.append(
                OrderedDict(
                    [
                        ("title", row["title"]),
                        ("urls", [SparkService._build_amazon_url(row.get("asin", ""))]),
                    ]
                )
            )

        return OrderedDict(
            [
                ("engine", "spark"),
                ("results", stats_results),
                ("movies", formatted_movies),
            ]
        )

    # =========================================================================
    # 2.5 经常合作的组合
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_collaborations(c_type="actor_actor", min_count=3, limit=50):
        """
        查询经常合作的组合 - Spark
        修正：增强脏数据过滤，确保结果干净
        """
        # 清洗逻辑：去除括号引号
        p1_clean = "trim(regexp_replace(person1_raw, \"[\\['\\]]\", ''))"
        p2_clean = "trim(regexp_replace(person2_raw, \"[\\['\\]]\", ''))"

        # 扩展黑名单：包含 JS 代码特征、评分、年份、UI 文案
        blacklist = [
            "Report",
            "Read more",
            "Verified Purchase",
            "Helpful",
            "Translate",
            "found this helpful",
            "stars",
            "2025",
            "function",
            "execute",
            "ready)",
            "var ",
            "lang)",
        ]

        # 构造过滤表达式
        filter_expr = " AND ".join(
            [
                f"NOT {p1_clean} LIKE '%{w}%' AND NOT {p2_clean} LIKE '%{w}%'"
                for w in blacklist
            ]
        )

        if c_type == "director_actor":
            sql = f"""
                SELECT 
                    {p1_clean} as person1,
                    {p2_clean} as person2,
                    COUNT(DISTINCT asin) as collab_count,
                    collect_set(asin) as asin_list
                FROM (
                    SELECT 
                        d as person1_raw,
                        a as person2_raw,
                        asin
                    FROM fact_movie
                    LATERAL VIEW explode(split(directors, ',')) t1 AS d
                    LATERAL VIEW explode(split(actors, ',')) t2 AS a
                    WHERE length(d) > 2 AND length(a) > 2
                ) tmp
                WHERE {p1_clean} != '' AND {p2_clean} != ''
                  AND {filter_expr}
                GROUP BY {p1_clean}, {p2_clean}
                HAVING COUNT(DISTINCT asin) >= {min_count}
                ORDER BY collab_count DESC, person1 ASC, person2 ASC
                LIMIT {limit}
            """
        else:
            # Actor - Actor
            sql = f"""
                SELECT 
                    {p1_clean} as person1,
                    {p2_clean} as person2,
                    COUNT(DISTINCT asin) as collab_count,
                    collect_set(asin) as asin_list
                FROM (
                    SELECT 
                        a1 as person1_raw,
                        a2 as person2_raw,
                        asin
                    FROM fact_movie
                    LATERAL VIEW explode(split(actors, ',')) t1 AS a1
                    LATERAL VIEW explode(split(actors, ',')) t2 AS a2
                    WHERE length(a1) > 2 AND length(a2) > 2 
                      AND trim(a1) < trim(a2) 
                ) tmp
                WHERE {filter_expr}
                GROUP BY {p1_clean}, {p2_clean}
                HAVING COUNT(DISTINCT asin) >= {min_count}
                ORDER BY collab_count DESC, person1 ASC, person2 ASC
                LIMIT {limit}
            """

        rows = SparkService._execute_query(sql)

        results = []
        for row in rows:
            asin_list = row.get("asin_list", [])
            sample_asins = asin_list[:5] if asin_list else []

            movies_detail = []
            if sample_asins:
                clean_asins = [aid.replace("'", "") for aid in sample_asins]
                ids_str = ",".join([f"'{aid}'" for aid in clean_asins])

                # 查询电影详情
                m_sql = f"SELECT title, asin FROM fact_movie WHERE asin IN ({ids_str})"
                m_rows = SparkService._execute_query(m_sql)

                for m_row in m_rows:
                    movies_detail.append(
                        OrderedDict(
                            [
                                ("title", m_row["title"]),
                                (
                                    "urls",
                                    [
                                        SparkService._build_amazon_url(
                                            m_row.get("asin", "")
                                        )
                                    ],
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

        return OrderedDict([("engine", "spark"), ("results", results)])
    
#################################################
# 2.5预聚合版
#################################################
#     @staticmethod
# @measure_time_with_result
# def query_collaborations(c_type="actor_actor", min_count=3, limit=50):
#     """
#     查询经常合作的组合 - Spark (使用预聚合表)
#     """
#     collaboration_type_map = {
#         "actor_actor": "actor-actor",
#         "director_actor": "director-actor",
#     }
#     target_type = collaboration_type_map.get(c_type, "actor-actor")

#     sql = f"""
#         SELECT 
#             dp1.person_name AS person1,
#             dp2.person_name AS person2,
#             apc.movie_count AS collab_count
#         FROM agg_person_collaboration apc
#         JOIN dim_person dp1 ON apc.person1_id = dp1.person_id
#         JOIN dim_person dp2 ON apc.person2_id = dp2.person_id
#         WHERE apc.collaboration_type = '{target_type}'
#           AND apc.movie_count >= {min_count}
#         ORDER BY apc.movie_count DESC, dp1.person_name ASC, dp2.person_name ASC
#         LIMIT {limit}
#     """

#     rows = SparkService._execute_query(sql)

#     results = []
#     for row in rows:
#         # 获取合作电影样例
#         movies_sql = f"""
#             SELECT DISTINCT title, asin
#             FROM fact_movie 
#             WHERE (actors LIKE '%{row["person1"]}%' AND actors LIKE '%{row["person2"]}%')
#                OR (directors LIKE '%{row["person1"]}%' AND actors LIKE '%{row["person2"]}%')
#                OR (actors LIKE '%{row["person1"]}%' AND directors LIKE '%{row["person2"]}%')
#             ORDER BY release_year DESC
#             LIMIT 5
#         """
        
#         movies_rows = SparkService._execute_query(movies_sql)
#         movies_detail = []
#         for m_row in movies_rows:
#             movies_detail.append(
#                 OrderedDict([
#                     ("title", m_row["title"]),
#                     ("urls", [SparkService._build_amazon_url(m_row.get("asin", ""))]),
#                 ])
#             )

#         results.append(
#             OrderedDict([
#                 ("collab_count", int(row["collab_count"])),
#                 ("movies", movies_detail),
#                 ("person1", row["person1"]),
#                 ("person2", row["person2"]),
#             ])
#         )

#     return OrderedDict([("engine", "spark"), ("results", results)])

    # =========================================================================
    # 2.6 电影类别查询统计
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_genre_stats(genre_name=None, limit=10, **kwargs):
        """
        电影类别查询 - Spark
        """
        fallback_genre = kwargs.get("genre")
        target_genre = genre_name if genre_name else fallback_genre

        print(f"\n[DEBUG] Spark query_genre_stats Called")
        print(f"[DEBUG] Final target_genre: {target_genre}")
        # ---------------

        col_name = "category"

        # 1. 判空处理
        if (
            not target_genre
            or str(target_genre).strip() == ""
            or str(target_genre).lower() == "none"
        ):
            print("[DEBUG] Returning ALL movies (No genre specified)")
            count_sql = "SELECT COUNT(*) as total FROM fact_movie"
            total = SparkService._execute_scalar(count_sql)

            movies_sql = f"""
                SELECT title, asin
                FROM fact_movie
                WHERE title IS NOT NULL
                ORDER BY avg_score DESC NULLS LAST, title ASC
                LIMIT {limit}
            """
            movies_rows = SparkService._execute_query(movies_sql)

            formatted_movies = []
            for row in movies_rows:
                formatted_movies.append(
                    OrderedDict(
                        [
                            ("title", row["title"]),
                            (
                                "urls",
                                [SparkService._build_amazon_url(row.get("asin", ""))],
                            ),
                        ]
                    )
                )

            return OrderedDict(
                [("count", total), ("engine", "spark"), ("movies", formatted_movies)]
            )

        # 2. 指定类别查询
        safe_genre = str(target_genre).strip().replace("'", "")
        print(f"[DEBUG] Spark Filtering for: {safe_genre}")

        # 2.1 统计该类别总数
        count_sql = f"""
            SELECT COUNT(*) as total
            FROM fact_movie
            WHERE {col_name} ILIKE '%{safe_genre}%'
        """
        total = SparkService._execute_scalar(count_sql)

        # 2.2 查询该类别的电影
        movies_sql = f"""
            SELECT title, asin
            FROM fact_movie
            WHERE {col_name} ILIKE '%{safe_genre}%'
              AND title IS NOT NULL
            ORDER BY avg_score DESC NULLS LAST, title ASC
            LIMIT {limit}
        """
        movies_rows = SparkService._execute_query(movies_sql)

        formatted_movies = []
        for row in movies_rows:
            formatted_movies.append(
                OrderedDict(
                    [
                        ("title", row["title"]),
                        ("urls", [SparkService._build_amazon_url(row.get("asin", ""))]),
                    ]
                )
            )

        return OrderedDict(
            [("count", total), ("engine", "spark"), ("movies", formatted_movies)]
        )

    # =========================================================================
    # 2.7 高评分电影查询
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_high_rated(min_score=4.5, page=1, page_size=20):
        """
        高评分电影查询 - Spark (Parquet版)
        """
        offset = (page - 1) * page_size
        limit_needed = offset + page_size

        # 1. 统计总数
        count_sql = f"""
            SELECT COUNT(*) as total 
            FROM fact_movie 
            WHERE CAST(avg_score AS DOUBLE) >= {min_score} 
              AND CAST(avg_score AS DOUBLE) <= 5.0
        """
        total = SparkService._execute_scalar(count_sql)

        # 2. 查询数据
        sql = f"""
            SELECT 
                m.title,
                m.asin,
                CAST(m.avg_score AS DOUBLE) as avg_score,
                -- 统计评分大于3.0的评论数
                COUNT(CASE WHEN r.score > 3.0 THEN 1 END) as pos_cnt
            FROM fact_movie m
            LEFT JOIN fact_review r ON m.asin = r.product_id
            WHERE CAST(m.avg_score AS DOUBLE) >= {min_score} 
              AND CAST(m.avg_score AS DOUBLE) <= 5.0
            GROUP BY m.title, m.asin, m.avg_score
            ORDER BY avg_score DESC, pos_cnt DESC, title ASC
            LIMIT {limit_needed}
        """

        all_rows = SparkService._execute_query(sql)
        paged_rows = all_rows[offset:limit_needed]

        formatted_results = []
        for row in paged_rows:
            formatted_results.append(
                OrderedDict(
                    [
                        ("title", row["title"]),
                        (
                            "avg_score",
                            float(row["avg_score"]) if row["avg_score"] else 0.0,
                        ),
                        ("positive_review_count", int(row["pos_cnt"])),
                        ("urls", [SparkService._build_amazon_url(row.get("asin", ""))]),
                    ]
                )
            )

        return OrderedDict(
            [("engine", "spark"), ("count", total), ("results", formatted_results)]
        )

    # =========================================================================
    # 2.8 多条件组合筛选
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_complex_filter(filters):
        """多条件组合筛选 - Spark"""
        limit = int(filters.get("limit", 10))
        # 默认只取前 N 条，Spark 通常不做深度分页
        # 如果需要分页，逻辑同上 (limit * page)

        where_clauses = ["1=1"]

        # 1. 构建过滤条件
        if filters.get("year"):
            # 假设 fact_movie 有 release_year 字段，或者通过 release_date 解析
            # 这里假设直接有 release_year 列 (性能更好)，如果没有请改回 year(to_date(...))
            where_clauses.append(f"release_year = {int(filters['year'])}")

        if filters.get("genre"):
            where_clauses.append(f"category ILIKE '%{filters['genre']}%'")

        if filters.get("director"):
            where_clauses.append(f"directors ILIKE '%{filters['director']}%'")

        # [新增] 演员筛选
        if filters.get("actor"):
            where_clauses.append(f"actors ILIKE '%{filters['actor']}%'")

        if filters.get("min_score"):
            where_clauses.append(f"avg_score >= {float(filters['min_score'])}")

        where_clauses.append("avg_score <= 5.0")

        where_str = " AND ".join(where_clauses)

        # 2. 统计总数
        count_sql = f"SELECT COUNT(*) as total FROM fact_movie WHERE {where_str}"
        total = SparkService._execute_scalar(count_sql)

        # 3. 查询详细数据
        # 提取第一个演员
        sql = f"""
            SELECT 
                title,
                asin,
                release_year as year,
                CAST(avg_score AS FLOAT) as score,
                trim(split(regexp_replace(category, \"[\\['\\]]\", ''), ',')[0]) as genre,
                trim(split(regexp_replace(directors, \"[\\['\\]]\", ''), ',')[0]) as director,
                trim(split(regexp_replace(actors, \"[\\['\\]]\", ''), ',')[0]) as actor
            FROM fact_movie
            WHERE {where_str}
            ORDER BY release_year DESC NULLS LAST, avg_score DESC NULLS LAST, title ASC
            LIMIT {limit}
        """
        rows = SparkService._execute_query(sql)

        # 4. 格式化结果
        results = []
        for row in rows:
            results.append(
                OrderedDict(
                    [
                        ("title", row["title"]),
                        ("year", row["year"]),
                        ("score", float(row["score"]) if row["score"] else 0.0),
                        ("genre", row["genre"]),
                        ("director", row["director"]),
                        ("actor", row["actor"]),
                        ("urls", [SparkService._build_amazon_url(row.get("asin", ""))]),
                    ]
                )
            )

        return OrderedDict([("engine", "spark"), ("results", results)])

    # =========================================================================
    # 2.9 最受关注的演员组合排行
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_popular_combos(size=2, genre=None, limit=10):
        """
        最受关注的演员组合排行 - Spark
        真实数据: 关联 fact_review 计算评论总数
        """
        blacklist = [
            "report",
            "read more",
            "verified purchase",
            "helpful",
            "comment",
            "people found this helpful",
            "one person found this helpful",
            "see all reviews",
            "top reviews",
            "reviewed in",
            "5.0 out of 5 stars",
            "translate review",
            "edition",
            "customer review",
            "search",
            "2025",
            "author",
        ]

        blacklist_sql = ""
        for term in blacklist:
            blacklist_sql += f" AND trim(actor) NOT ILIKE '%{term}%'"
        blacklist_sql += " AND length(trim(actor)) > 2 "

        genre_clause = ""
        if genre:
            genre_clause = f"AND category ILIKE '%{genre}%'"

        # 1. 预计算每部电影的评论数
        # 假设 fact_review 已注册, 且列名为 product_id
        movie_reviews_sql = """
            SELECT product_id as asin, COUNT(*) as review_cnt 
            FROM fact_review 
            GROUP BY product_id
        """

        # 2. 演员拆分视图
        actor_view = f"""
            SELECT asin, trim(actor) as actor_name
            FROM fact_movie
            LATERAL VIEW explode(split(regexp_replace(actors, \"[\\['\\]]\", ''), ',')) t AS actor
            WHERE 1=1 {genre_clause} {blacklist_sql}
        """

        if size == 2:
            sql = f"""
                WITH 
                movie_rc AS ({movie_reviews_sql}),
                clean_actors AS ({actor_view})
                
                SELECT 
                    t1.actor_name as person1,
                    t2.actor_name as person2,
                    -- 统计该组合每部共同电影的评论数之和
                    SUM(COALESCE(mr.review_cnt, 0)) as review_count_total,
                    collect_set(t1.asin) as asin_list
                FROM clean_actors t1
                JOIN clean_actors t2 ON t1.asin = t2.asin
                -- 关联评论统计
                LEFT JOIN movie_rc mr ON t1.asin = mr.asin
                WHERE t1.actor_name < t2.actor_name
                GROUP BY t1.actor_name, t2.actor_name
                ORDER BY review_count_total DESC, person1 ASC, person2 ASC
                LIMIT {limit}
            """
        elif size == 3:
            sql = f"""
                WITH 
                movie_rc AS ({movie_reviews_sql}),
                clean_actors AS ({actor_view})
                
                SELECT 
                    t1.actor_name as person1,
                    t2.actor_name as person2,
                    t3.actor_name as person3,
                    SUM(COALESCE(mr.review_cnt, 0)) as review_count_total,
                    collect_set(t1.asin) as asin_list
                FROM clean_actors t1
                JOIN clean_actors t2 ON t1.asin = t2.asin
                JOIN clean_actors t3 ON t1.asin = t3.asin
                LEFT JOIN movie_rc mr ON t1.asin = mr.asin
                WHERE t1.actor_name < t2.actor_name AND t2.actor_name < t3.actor_name
                GROUP BY t1.actor_name, t2.actor_name, t3.actor_name
                ORDER BY review_count_total DESC, person1 ASC, person2 ASC, person3 ASC
                LIMIT {limit}
            """
        else:
            return OrderedDict([("engine", "spark"), ("results", [])])

        rows = SparkService._execute_query(sql)

        results = []
        for row in rows:
            if size == 2:
                combo = sorted([row["person1"], row["person2"]])
            else:
                combo = sorted([row["person1"], row["person2"], row["person3"]])

            movies = []
            asin_list = row.get("asin_list", [])
            if asin_list:
                clean_asins = [aid.replace("'", "") for aid in asin_list]
                sample_asins = clean_asins[:3]
                ids_str = ",".join([f"'{aid}'" for aid in sample_asins])

                if ids_str:
                    m_sql = (
                        f"SELECT title, asin FROM fact_movie WHERE asin IN ({ids_str})"
                    )
                    m_rows = SparkService._execute_query(m_sql)
                    for m_row in m_rows:
                        movies.append(
                            OrderedDict(
                                [
                                    ("title", m_row["title"]),
                                    (
                                        "urls",
                                        [
                                            SparkService._build_amazon_url(
                                                m_row.get("asin", "")
                                            )
                                        ],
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

        return OrderedDict([("engine", "spark"), ("results", results)])

#################################################
# 2.9预聚合版
#################################################
# @staticmethod
# @measure_time_with_result
# def query_popular_combos(size=2, genre=None, limit=10):
#     """
#     最受关注的演员组合排行 - Spark (基于预聚合表逻辑)
#     """
#     if size == 2:
#         if genre:
#             # 按类型查询二人组合
#             sql = f"""
#                 WITH combo_reviews AS (
#                     SELECT 
#                         dp1.person_name AS actor1,
#                         dp2.person_name AS actor2,
#                         adg.movie_count,
#                         -- 统计该组合的评论总数
#                         COALESCE(SUM(mr.review_cnt), 0) AS review_count_total
#                     FROM agg_actor_duo_by_genre adg
#                     JOIN dim_genre dg ON adg.genre_id = dg.genre_id
#                     JOIN dim_person dp1 ON adg.actor1_id = dp1.person_id
#                     JOIN dim_person dp2 ON adg.actor2_id = dp2.person_id
#                     LEFT JOIN (
#                         SELECT product_id, COUNT(*) as review_cnt 
#                         FROM fact_review 
#                         GROUP BY product_id
#                     ) mr ON EXISTS (
#                         SELECT 1 FROM fact_movie fm 
#                         WHERE fm.asin = mr.product_id 
#                           AND fm.actors LIKE CONCAT('%', dp1.person_name, '%')
#                           AND fm.actors LIKE CONCAT('%', dp2.person_name, '%')
#                     )
#                     WHERE dg.genre_name LIKE '%{genre}%'
#                     GROUP BY dp1.person_name, dp2.person_name, adg.movie_count
#                 )
#                 SELECT actor1, actor2, review_count_total
#                 FROM combo_reviews
#                 ORDER BY review_count_total DESC, actor1 ASC, actor2 ASC
#                 LIMIT {limit}
#             """
#         else:
#             # 不限类型的二人组合
#             sql = f"""
#                 WITH combo_reviews AS (
#                     SELECT 
#                         dp1.person_name AS actor1,
#                         dp2.person_name AS actor2,
#                         apc.movie_count,
#                         -- 统计该组合的评论总数
#                         COALESCE(SUM(mr.review_cnt), 0) AS review_count_total
#                     FROM agg_person_collaboration apc
#                     JOIN dim_person dp1 ON apc.person1_id = dp1.person_id
#                     JOIN dim_person dp2 ON apc.person2_id = dp2.person_id
#                     LEFT JOIN (
#                         SELECT product_id, COUNT(*) as review_cnt 
#                         FROM fact_review 
#                         GROUP BY product_id
#                     ) mr ON EXISTS (
#                         SELECT 1 FROM fact_movie fm 
#                         WHERE fm.asin = mr.product_id 
#                           AND fm.actors LIKE CONCAT('%', dp1.person_name, '%')
#                           AND fm.actors LIKE CONCAT('%', dp2.person_name, '%')
#                     )
#                     WHERE apc.collaboration_type = 'actor-actor'
#                     GROUP BY dp1.person_name, dp2.person_name, apc.movie_count
#                 )
#                 SELECT actor1, actor2, review_count_total
#                 FROM combo_reviews
#                 ORDER BY review_count_total DESC, actor1 ASC, actor2 ASC
#                 LIMIT {limit}
#             """
            
#     elif size == 3:
#         # 三人组合（实时计算，但使用干净数据逻辑）
#         genre_clause = f"AND category LIKE '%{genre}%'" if genre else ""
        
#         sql = f"""
#             WITH 
#             movie_reviews AS (
#                 SELECT product_id as asin, COUNT(*) as review_cnt 
#                 FROM fact_review 
#                 GROUP BY product_id
#             ),
#             clean_actors AS (
#                 SELECT asin, trim(actor) as actor_name
#                 FROM fact_movie
#                 LATERAL VIEW explode(split(regexp_replace(actors, \"[\\['\\]]\", ''), ',')) t AS actor
#                 WHERE length(trim(actor)) > 3
#                   AND trim(actor) NOT LIKE '%review%'
#                   AND trim(actor) NOT LIKE '%helpful%'
#                   AND trim(actor) NOT LIKE '%2025%'
#                   AND trim(actor) NOT LIKE '%function%'
#                   AND trim(actor) NOT LIKE '%report%'
#                   {genre_clause}
#             )
#             SELECT 
#                 t1.actor_name as actor1,
#                 t2.actor_name as actor2,
#                 t3.actor_name as actor3,
#                 SUM(COALESCE(mr.review_cnt, 0)) as review_count_total,
#                 collect_set(t1.asin) as asin_list
#             FROM clean_actors t1
#             JOIN clean_actors t2 ON t1.asin = t2.asin
#             JOIN clean_actors t3 ON t1.asin = t3.asin
#             LEFT JOIN movie_reviews mr ON t1.asin = mr.asin
#             WHERE t1.actor_name < t2.actor_name AND t2.actor_name < t3.actor_name
#             GROUP BY t1.actor_name, t2.actor_name, t3.actor_name
#             ORDER BY review_count_total DESC, actor1 ASC, actor2 ASC, actor3 ASC
#             LIMIT {limit}
#         """
#     else:
#         return OrderedDict([("engine", "spark"), ("results", [])])

#     rows = SparkService._execute_query(sql)

#     results = []
#     for row in rows:
#         if size == 2:
#             combo = sorted([row["actor1"], row["actor2"]])
#             # 获取该组合的电影
#             movies_sql = f"""
#                 SELECT DISTINCT title, asin
#                 FROM fact_movie 
#                 WHERE actors LIKE '%{row["actor1"]}%' 
#                   AND actors LIKE '%{row["actor2"]}%'
#                 ORDER BY release_year DESC
#                 LIMIT 3
#             """
#         else:
#             combo = sorted([row["actor1"], row["actor2"], row["actor3"]])
#             # 处理三人组合的电影列表
#             asin_list = row.get("asin_list", [])
#             if asin_list:
#                 clean_asins = [aid.replace("'", "") for aid in asin_list]
#                 sample_asins = clean_asins[:3]
#                 ids_str = ",".join([f"'{aid}'" for aid in sample_asins])
#                 movies_sql = f"SELECT title, asin FROM fact_movie WHERE asin IN ({ids_str})"
#             else:
#                 movies_sql = None

#         movies = []
#         if movies_sql:
#             movies_rows = SparkService._execute_query(movies_sql)
#             for m_row in movies_rows:
#                 movies.append(
#                     OrderedDict([
#                         ("title", m_row["title"]),
#                         ("urls", [SparkService._build_amazon_url(m_row.get("asin", ""))]),
#                     ])
#                 )

#         results.append(
#             OrderedDict([
#                 ("combo", combo),
#                 ("review_count_total", int(row["review_count_total"])),
#                 ("movies", movies),
#             ])
#         )

#     return OrderedDict([("engine", "spark"), ("results", results)])