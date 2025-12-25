"""
Spark Service Layer
电影数据仓库 - Spark SQL 查询服务

该模块实现了所有 Spark SQL 相关的数据查询逻辑。
返回格式严格遵循 API 文档规范，并保持与 PostgreSQL 版本一致的接口定义。
"""

import time
import os
import shutil
from functools import wraps
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, year, date_format, quarter, expr

# =========================================================================
# 0. 环境初始化与缓存配置
# =========================================================================


def get_spark_session():
    """获取 Spark 会话 (包含针对 Windows 环境的防崩溃修复 + 缓存优化)"""

    # -----------------------------------------------------------
    # 1. 修复 Windows 环境问题：手动创建 warehouse 目录
    # -----------------------------------------------------------
    warehouse_dir = os.path.join(os.getcwd(), "spark-warehouse")
    if not os.path.exists(warehouse_dir):
        try:
            os.makedirs(warehouse_dir)
        except:
            pass

    # 强制设置 Hadoop 目录（即使本地没有安装，也能骗过一部分检查）
    os.environ["HADOOP_HOME"] = "C:\\hadoop"

    # 初始化 Spark Session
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

    # 屏蔽非错误日志
    spark.sparkContext.setLogLevel("ERROR")

    # -----------------------------------------------------------
    # 2. 数据加载与缓存逻辑
    # -----------------------------------------------------------
    # 检查内存中是否已经缓存了这张表
    try:
        # 尝试做一个简单的查询，如果成功说明表已存在
        spark.sql("SELECT 1 FROM fact_movie LIMIT 1").collect()
    except:
        try:
            print(" [Spark] 正在初始化数据视图...")
            parquet_path = "C:/data/movies.parquet"
            # 容错：如果 Parquet 不存在，尝试读 CSV
            if not os.path.exists(parquet_path):
                parquet_path = "C:/data/movies.csv"

            # 读取数据
            if parquet_path.endswith(".csv"):
                df = spark.read.option("header", True).csv(parquet_path)
            else:
                df = spark.read.parquet(parquet_path)

            # 3. 列名对齐 (把 CSV/Parquet 的列名统一为 SQL 需要的格式)
            # 假设 Spark 数据源是宽表结构，包含 actors_raw, genres_raw 等字段
            renames = {
                "product_id": "asin",
                "rating": "avg_score",
                "time": "release_date",
                "review_count": "source_count",  # 假设对应 PG 的 source_count
            }
            for old, new in renames.items():
                if old in df.columns:
                    df = df.withColumnRenamed(old, new)

            # 类型转换
            if "avg_score" in df.columns:
                df = df.withColumn("avg_score", col("avg_score").cast("float"))
            if "source_count" in df.columns:
                df = df.withColumn("source_count", col("source_count").cast("int"))

            # 补全年份字段
            if "release_year" not in df.columns and "release_date" in df.columns:
                df = df.withColumn("release_date_dt", to_date(col("release_date")))
                df = df.withColumn("release_year", year(col("release_date_dt")))

            # 4. 注册为临时视图
            df.createOrReplaceTempView("fact_movie")

            # -----------------------------------------------------------
            #  性能关键：启用缓存 (Cache)
            # -----------------------------------------------------------
            print(" [Spark] 正在将数据加载到内存缓存 (Cache)... 这可能需要几秒钟...")

            # 标记表为缓存状态
            spark.sql("CACHE TABLE fact_movie")

            #  强制触发 Action，使缓存立即生效
            row_count = spark.sql("SELECT COUNT(*) FROM fact_movie").collect()[0][0]

            print(f" [Spark] 缓存完毕! 共加载 {row_count} 条数据。后续查询将飞快。")

        except Exception as e:
            print(f" [Spark] 数据加载严重失败: {e}")

    return spark


def measure_time_with_result(func):
    """
    装饰器：测量函数执行时间，并将结果包装成标准响应格式
    返回: {"engine": "spark", "execution_time_ms": xxx, "results": [...], ...}
    """

    @wraps(func)
    def wrapper(*args, **kwargs):
        start_time = time.perf_counter()
        try:
            result = func(*args, **kwargs)
        except Exception as e:
            print(f" Spark执行出错: {e}")
            # 发生错误时返回空结果，避免 API 崩溃
            return {"engine": "spark", "error": str(e), "results": []}

        end_time = time.perf_counter()
        execution_time_ms = round((end_time - start_time) * 1000, 2)

        # 如果返回的已经是字典且包含 results，直接添加时间
        if isinstance(result, dict):
            result["engine"] = "spark"
            result["execution_time_ms"] = execution_time_ms
            return result

        # 否则包装成标准格式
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
        """
        通用查询执行器
        返回: List[dict]
        """
        spark = get_spark_session()
        try:
            # print(f"Executing Spark SQL: {query}") # 调试用
            df = spark.sql(query)
            # 限制最大返回行数，防止前端崩溃
            return [row.asDict() for row in df.limit(1000).collect()]
        except Exception as e:
            print(f" [Spark SQL Error]: {e}")
            print(f"   Query: {query}")
            return []

    @staticmethod
    def _execute_scalar(query):
        """执行返回单值的查询 (如 COUNT)"""
        spark = get_spark_session()
        try:
            row = spark.sql(query).first()
            return row[0] if row else 0
        except Exception:
            return 0

    @staticmethod
    def _build_amazon_url(asin):
        """构建 Amazon 产品链接"""
        return f"http://amazon.com/dp/{asin}"

    @staticmethod
    def _format_movies_list(rows, title_key="title", asin_key="asin"):
        """
        将查询结果格式化为 movies 列表
        格式: [{"title": "xxx", "urls": ["http://amazon.com/dp/xxx"]}]
        """
        movies = []
        for row in rows:
            title = row.get(title_key, "Unknown")
            asin = row.get(asin_key, "")
            movies.append(
                {
                    "title": title,
                    "urls": [SparkService._build_amazon_url(asin)] if asin else [],
                }
            )
        return movies

    # =========================================================================
    # 2.1 按时间查询统计电影数量
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_by_time(granularity="year", time_value=None, limit=10):
        # Spark SQL 日期函数适配
        if granularity == "month":
            group_expr = "date_format(to_date(release_date), 'yyyy-MM')"
        elif granularity == "quarter":
            group_expr = "concat(year(to_date(release_date)), '-Q', quarter(to_date(release_date)))"
        elif granularity == "day_of_week":
            group_expr = "date_format(to_date(release_date), 'EEEE')"
        else:  # year
            group_expr = "CAST(year(to_date(release_date)) AS STRING)"

        # 统计 SQL
        stats_sql = f"""
            SELECT {group_expr} AS time_point, COUNT(*) AS count
            FROM fact_movie
            WHERE release_date IS NOT NULL
            GROUP BY {group_expr}
            ORDER BY time_point
        """
        stats_results = SparkService._execute_query(stats_sql)

        # 电影明细 SQL
        where_clauses = ["release_date IS NOT NULL"]

        if time_value:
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

        movies_sql = f"""
            SELECT title, asin, release_year, avg_score
            FROM fact_movie
            WHERE {where_str}
            ORDER BY release_year DESC, avg_score DESC NULLS LAST, title ASC
            LIMIT {limit}
        """
        movies_rows = SparkService._execute_query(movies_sql)

        return {
            "results": stats_results or [],
            "movies": SparkService._format_movies_list(movies_rows or []),
        }

    # =========================================================================
    # 2.2 按电影名称查询版本数
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_movie_versions(title="", page=1, page_size=20):
        safe_title = title.replace("'", "")
        offset = (page - 1) * page_size

        # 1. 统计总匹配行数
        count_sql = f"""
            SELECT COUNT(*) AS total
            FROM fact_movie
            WHERE title ILIKE '%{safe_title}%'
        """
        total = SparkService._execute_scalar(count_sql)

        # 2. 查询数据
        sql = f"""
            SELECT 
                title,
                COALESCE(merged_count, 1) as version_count,
                asin
            FROM fact_movie
            WHERE title ILIKE '%{safe_title}%'
            ORDER BY version_count DESC, title ASC
            LIMIT {page_size * 5} 
        """

        all_rows = SparkService._execute_query(sql)
        paged_rows = all_rows[offset : offset + page_size]

        results = []
        for row in paged_rows:
            asin = row.get("asin", "")
            results.append(
                {
                    "title": row["title"],
                    "version_count": int(row["version_count"]),
                    "urls": [SparkService._build_amazon_url(asin)] if asin else [],
                }
            )

        return {
            "results": results,
            "total": total,
            "page": page,
            "page_size": page_size,
        }

    # =========================================================================
    # 2.3 导演作品查询统计
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_director_stats(director_name="", page=1, page_size=20):
        safe_name = director_name.replace("'", "")
        offset = (page - 1) * page_size

        # 清洗逻辑
        clean_expr = "trim(regexp_replace(d, \"[\\['\\]]\", ''))"

        if not director_name:
            # Top N 导演
            sql = f"""
                SELECT {clean_expr} as name, COUNT(*) as movie_count
                FROM fact_movie
                LATERAL VIEW explode(split(directors, ',')) t AS d
                WHERE length({clean_expr}) > 1 
                  AND {clean_expr} NOT ILIKE '%Various%'
                GROUP BY {clean_expr}
                ORDER BY movie_count DESC
                LIMIT {page_size}
            """
            results = SparkService._execute_query(sql) if page == 1 else []
            return {"results": results, "movies": []}

        # 指定导演统计
        stats_sql = f"""
            SELECT {clean_expr} as name, COUNT(*) as movie_count
            FROM fact_movie
            LATERAL VIEW explode(split(directors, ',')) t AS d
            WHERE {clean_expr} ILIKE '%{safe_name}%'
            GROUP BY {clean_expr}
        """
        stats_results = SparkService._execute_query(stats_sql)

        # 电影列表
        movies_sql = f"""
            SELECT title, asin, release_year, avg_score
            FROM fact_movie
            WHERE directors ILIKE '%{safe_name}%'
            ORDER BY release_year DESC NULLS LAST, title ASC
            LIMIT {page_size * 2}
        """
        all_movies = SparkService._execute_query(movies_sql)
        paged_movies = all_movies[offset : offset + page_size]

        return {
            "results": stats_results or [],
            "movies": SparkService._format_movies_list(paged_movies),
            "page": page,
            "page_size": page_size,
        }

    # =========================================================================
    # 2.4 演员参演查询统计
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_actor_stats(actor_name="", page=1, page_size=20):
        safe_name = actor_name.replace("'", "")
        offset = (page - 1) * page_size

        clean_expr = "trim(regexp_replace(a, \"[\\['\\]]\", ''))"

        if not actor_name:
            # Top N 演员
            sql = f"""
                SELECT {clean_expr} as name, 'Actor' as role_type, COUNT(*) as count
                FROM fact_movie
                LATERAL VIEW explode(split(actors, ',')) t AS a
                WHERE length({clean_expr}) > 1 
                GROUP BY {clean_expr}
                ORDER BY count DESC
                LIMIT {page_size}
            """
            results = SparkService._execute_query(sql) if page == 1 else []
            return {"results": results, "movies": []}

        # 指定演员统计
        stats_sql = f"""
            SELECT {clean_expr} as name, 'Actor' as role_type, COUNT(*) as count
            FROM fact_movie
            LATERAL VIEW explode(split(actors, ',')) t AS a
            WHERE {clean_expr} ILIKE '%{safe_name}%'
            GROUP BY {clean_expr}
        """
        stats_results = SparkService._execute_query(stats_sql)

        # 电影列表
        movies_sql = f"""
            SELECT title, asin, release_year, avg_score
            FROM fact_movie
            WHERE actors ILIKE '%{safe_name}%'
            ORDER BY release_year DESC NULLS LAST, title ASC
            LIMIT {page_size * 2}
        """
        all_movies = SparkService._execute_query(movies_sql)
        paged_movies = all_movies[offset : offset + page_size]

        return {
            "results": stats_results or [],
            "movies": SparkService._format_movies_list(paged_movies),
            "page": page,
            "page_size": page_size,
        }

    # =========================================================================
    # 2.5 经常合作的组合
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_collaborations(c_type="actor_actor", min_count=3, limit=50):
        # Spark 实现自连接开销较大，这里使用 explode 后自连接

        if c_type == "director_actor":
            sql = f"""
                SELECT 
                    director_raw as person1,
                    trim(actor) as person2,
                    COUNT(DISTINCT asin) as collab_count,
                    collect_set(asin) as asin_list
                FROM fact_movie
                LATERAL VIEW explode(split(actors_raw, ',')) t AS actor
                WHERE director_raw IS NOT NULL AND trim(actor) != ''
                GROUP BY director_raw, trim(actor)
                HAVING COUNT(DISTINCT asin) >= {min_count}
                ORDER BY collab_count DESC
                LIMIT {limit}
            """
        else:
            sql = f"""
                SELECT 
                    trim(a1.actor) as person1,
                    trim(a2.actor) as person2,
                    COUNT(DISTINCT t1.asin) as collab_count,
                    collect_set(t1.asin) as asin_list
                FROM 
                    (SELECT asin, explode(split(actors_raw, ',')) as actor FROM fact_movie) a1
                JOIN 
                    (SELECT asin, explode(split(actors_raw, ',')) as actor FROM fact_movie) a2
                ON a1.asin = a2.asin AND trim(a1.actor) < trim(a2.actor)
                GROUP BY trim(a1.actor), trim(a2.actor)
                HAVING COUNT(DISTINCT t1.asin) >= {min_count}
                ORDER BY collab_count DESC
                LIMIT {limit}
            """

            sql = f"""
                WITH top_movies AS (SELECT asin, actors_raw FROM fact_movie LIMIT 500)
                SELECT 
                    trim(t1.actor) as person1,
                    trim(t2.actor) as person2,
                    COUNT(*) as collab_count,
                    collect_set(tm.asin) as asin_list
                FROM top_movies tm
                LATERAL VIEW explode(split(actors_raw, ',')) t1 AS actor
                LATERAL VIEW explode(split(actors_raw, ',')) t2 AS actor
                WHERE trim(t1.actor) < trim(t2.actor)
                GROUP BY trim(t1.actor), trim(t2.actor)
                HAVING COUNT(*) >= {min_count}
                ORDER BY collab_count DESC
                LIMIT {limit}
            """

        rows = SparkService._execute_query(sql)

        results = []
        for row in rows:
            asin_list = row.get("asin_list", [])
            sample_asins = asin_list[:5] if asin_list else []

            # 获取电影详情
            movies = []
            if sample_asins:
                ids_str = ",".join([f"'{aid}'" for aid in sample_asins])
                m_sql = f"SELECT title, asin FROM fact_movie WHERE asin IN ({ids_str})"
                m_rows = SparkService._execute_query(m_sql)
                movies = SparkService._format_movies_list(m_rows)

            results.append(
                {
                    "person1": row["person1"],
                    "person2": row["person2"],
                    "collab_count": row["collab_count"],
                    "movies": movies,
                }
            )

        return {"results": results}

    # =========================================================================
    # 2.6 电影类别查询统计
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_genre_stats(genre_name=None, limit=10):

        col_name = "category"
        clean_expr = f"trim(regexp_replace({col_name}, \"[\\['\\]]\", ''))"

        # 统计各类别数量
        stats_sql = f"""
            SELECT {clean_expr} as genre, COUNT(DISTINCT asin) as count
            FROM fact_movie
            LATERAL VIEW explode(split({col_name}, ',')) t AS g
            WHERE length({clean_expr}) > 1
            GROUP BY {clean_expr}
            ORDER BY count DESC
        """
        stats_results = SparkService._execute_query(stats_sql)

        # 获取示例电影

        where_clause = "1=1"
        if genre_name:
            safe_genre = genre_name.replace("'", "")
            where_clause = f"{col_name} ILIKE '%{safe_genre}%'"

        movies_sql = f"""
            SELECT title, asin, avg_score
            FROM fact_movie
            WHERE {where_clause}
            ORDER BY avg_score DESC NULLS LAST, title ASC
            LIMIT {limit}
        """
        movies_rows = SparkService._execute_query(movies_sql)

        return {
            "results": stats_results or [],
            "movies": SparkService._format_movies_list(movies_rows or []),
        }

    # =========================================================================
    # 2.7 高评分电影查询
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_high_rated(min_score=4.5, page=1, page_size=20):
        offset = (page - 1) * page_size

        count_sql = f"SELECT COUNT(*) as total FROM fact_movie WHERE avg_score >= {min_score} AND avg_score <= 5.0"
        total = SparkService._execute_scalar(count_sql)

        sql = f"""
            SELECT 
                title,
                asin,
                CAST(avg_score AS FLOAT) as avg_score,
                COALESCE(merged_count, 0) as review_count,
                release_year
            FROM fact_movie
            WHERE avg_score >= {min_score} AND avg_score <= 5.0
            ORDER BY avg_score DESC, review_count DESC NULLS LAST, title ASC
            LIMIT {page_size * 5}
        """
        all_rows = SparkService._execute_query(sql)
        paged_rows = all_rows[offset : offset + page_size]

        results = []
        for row in paged_rows:
            results.append(
                {
                    "title": row["title"],
                    "avg_score": float(row["avg_score"]) if row["avg_score"] else 0,
                    "review_count": row["review_count"] or 0,
                    "urls": [SparkService._build_amazon_url(row["asin"])],
                }
            )

        return {
            "results": results,
            "total": total,
            "page": page,
            "page_size": page_size,
        }

    # =========================================================================
    # 2.8 多条件组合筛选
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_complex_filter(filters):
        page = int(filters.get("page", 1))
        limit = int(filters.get("limit", 20))
        offset = (page - 1) * limit

        where_clauses = ["1=1"]

        # 1. 年份筛选
        if filters.get("year"):
            where_clauses.append(
                f"year(to_date(release_date)) = {int(filters['year'])}"
            )

        # 2. 类别筛选
        if filters.get("genre"):
            where_clauses.append(f"category ILIKE '%{filters['genre']}%'")

        # 3. 导演筛选
        if filters.get("director"):
            where_clauses.append(f"directors ILIKE '%{filters['director']}%'")

        # 4. 评分筛选
        if filters.get("min_score"):
            where_clauses.append(f"avg_score >= {float(filters['min_score'])}")

        # 5. 脏数据过滤 (与 PG 保持一致)
        where_clauses.append("avg_score <= 5.0")

        where_str = " AND ".join(where_clauses)

        # 统计总数
        count_sql = f"SELECT COUNT(*) as total FROM fact_movie WHERE {where_str}"
        total = SparkService._execute_scalar(count_sql)

        # 查询数据
        sql = f"""
            SELECT 
                title,
                asin,
                year(to_date(release_date)) as year,
                CAST(avg_score AS FLOAT) as score,
                trim(split(regexp_replace(category, \"[\\['\\]]\", ''), ',')[0]) as genre,
                trim(split(regexp_replace(directors, \"[\\['\\]]\", ''), ',')[0]) as director
            FROM fact_movie
            WHERE {where_str}
            ORDER BY release_year DESC NULLS LAST, avg_score DESC NULLS LAST, title ASC
            LIMIT {limit * 5}
        """
        all_rows = SparkService._execute_query(sql)
        paged_rows = all_rows[offset : offset + limit]

        results = []
        for row in paged_rows:
            results.append(
                {
                    "title": row["title"],
                    "year": row["year"],
                    "score": float(row["score"]) if row["score"] else None,
                    "genre": row["genre"],
                    "director": row["director"],
                    "urls": [SparkService._build_amazon_url(row["asin"])],
                }
            )

        return {"results": results, "total": total, "page": page, "limit": limit}

    # =========================================================================
    # 2.9 最受关注的演员组合排行
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_popular_combos(size=2, genre=None, limit=10):
        # 1. 黑名单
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
        blacklist_sql += " AND length(trim(actor)) > 1 "

        genre_clause = ""
        if genre:
            genre_clause = f"AND category ILIKE '%{genre}%'"

        actor_view = f"""
            SELECT asin, trim(actor) as actor_name
            FROM fact_movie
            LATERAL VIEW explode(split(regexp_replace(actors, \"[\\['\\]]\", ''), ',')) t AS actor
            WHERE 1=1 {genre_clause} {blacklist_sql}
        """

        if size == 2:
            sql = f"""
                WITH clean_actors AS ({actor_view})
                SELECT 
                    t1.actor_name as person1,
                    t2.actor_name as person2,
                    COUNT(DISTINCT t1.asin) as review_count_total,
                    collect_set(t1.asin) as asin_list
                FROM clean_actors t1
                JOIN clean_actors t2 ON t1.asin = t2.asin
                WHERE t1.actor_name < t2.actor_name
                GROUP BY t1.actor_name, t2.actor_name
                ORDER BY review_count_total DESC, person1 ASC, person2 ASC
                LIMIT {limit}
            """
        elif size == 3:
            sql = f"""
                WITH clean_actors AS ({actor_view})
                SELECT 
                    t1.actor_name as person1,
                    t2.actor_name as person2,
                    t3.actor_name as person3,
                    COUNT(DISTINCT t1.asin) as review_count_total,
                    collect_set(t1.asin) as asin_list
                FROM clean_actors t1
                JOIN clean_actors t2 ON t1.asin = t2.asin
                JOIN clean_actors t3 ON t1.asin = t3.asin
                WHERE t1.actor_name < t2.actor_name AND t2.actor_name < t3.actor_name
                GROUP BY t1.actor_name, t2.actor_name, t3.actor_name
                ORDER BY review_count_total DESC, person1 ASC, person2 ASC, person3 ASC
                LIMIT {limit}
            """
        else:
            return {"results": []}

        rows = SparkService._execute_query(sql)

        results = []
        for row in rows:
            if size == 2:
                combo = sorted([row["person1"], row["person2"]])
            else:
                combo = sorted([row["person1"], row["person2"], row["person3"]])

            asin_list = row.get("asin_list", [])
            movies = []
            if asin_list:
                sample_asins = asin_list[:3]
                ids_str = ",".join([f"'{aid}'" for aid in sample_asins])
                if ids_str:
                    m_sql = (
                        f"SELECT title, asin FROM fact_movie WHERE asin IN ({ids_str})"
                    )
                    m_rows = SparkService._execute_query(m_sql)
                    movies = SparkService._format_movies_list(m_rows)

            results.append(
                {
                    "combo": combo,
                    "review_count_total": row["review_count_total"],
                    "movies": movies,
                }
            )

        # 在 Python 层面再做一次统一排序
        # 排序规则：先按次数倒序，次数相同时，按第一个人名升序，再按第二个人名升序
        results.sort(
            key=lambda x: (-x["review_count_total"], x["combo"][0], x["combo"][1])
        )

        return {"results": results}
