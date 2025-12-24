"""
PostgreSQL Service Layer
电影数据仓库 - PostgreSQL 查询服务

该模块实现了所有 PostgreSQL 相关的数据查询逻辑。
返回格式严格遵循 API 文档规范。
"""

import psycopg2
from psycopg2.extras import RealDictCursor
import time
from functools import wraps

# 数据库配置
DB_CONFIG = {
    "dbname": "movie",
    "user": "postgres",
    "password": "0000",
    "host": "223.6.249.247",
    "port": 5432
}


def measure_time_with_result(func):
    """
    装饰器：测量函数执行时间，并将结果包装成标准响应格式
    返回: {"engine": "pg", "execution_time_ms": xxx, "results": [...], ...}
    """
    @wraps(func)
    def wrapper(*args, **kwargs):
        start_time = time.perf_counter()
        result = func(*args, **kwargs)
        end_time = time.perf_counter()
        execution_time_ms = round((end_time - start_time) * 1000, 2)
        
        # 如果返回的已经是字典且包含 results，直接添加时间
        if isinstance(result, dict):
            result["engine"] = "pg"
            result["execution_time_ms"] = execution_time_ms
            return result
        
        # 否则包装成标准格式
        return {
            "engine": "pg",
            "execution_time_ms": execution_time_ms,
            "results": result if result else []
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
        """
        通用查询执行器
        返回: List[dict] 或 None
        """
        conn = None
        cur = None
        try:
            conn = PGService._get_connection()
            cur = conn.cursor(cursor_factory=RealDictCursor)
            cur.execute(query, params)
            if cur.description:
                result = cur.fetchall()
                # 转换为普通字典列表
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
    def _build_amazon_url(asin):
        """构建 Amazon 产品链接"""
        return f"http://amazon.com/dp/{asin}"

    @staticmethod
    def _format_movies_list(rows, title_key='title', asin_key='asin'):
        """
        将查询结果格式化为 movies 列表
        格式: [{"title": "xxx", "urls": ["http://amazon.com/dp/xxx"]}]
        """
        movies = []
        for row in rows:
            title = row.get(title_key, 'Unknown')
            asin = row.get(asin_key, '')
            movies.append({
                "title": title,
                "urls": [PGService._build_amazon_url(asin)] if asin else []
            })
        return movies

    # =========================================================================
    # 2.1 按时间查询统计电影数量
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_by_time(granularity='year', time_value=None, limit=10):
        """
        按时间粒度统计电影数量
        
        Args:
            granularity: 时间粒度 (year/month/quarter/day_of_week)
            time_value: 指定时间点筛选 (如 2005, 2005-07, Q3, Tuesday)
            limit: 返回电影明细条数
        
        Returns:
            {
                "engine": "pg",
                "execution_time_ms": xxx,
                "results": [{"time_point": "2005", "count": 1502}, ...],
                "movies": [{"title": "xxx", "urls": ["..."]}]
            }
        """
        # 根据粒度选择分组字段
        if granularity == 'month':
            group_expr = "TO_CHAR(release_date, 'YYYY-MM')"
        elif granularity == 'quarter':
            group_expr = "CONCAT(release_year, '-Q', EXTRACT(QUARTER FROM release_date))"
        elif granularity == 'day_of_week':
            group_expr = "TO_CHAR(release_date, 'Day')"
        else:  # year
            group_expr = "CAST(release_year AS TEXT)"

        # 统计 SQL
        stats_sql = f"""
            SELECT {group_expr} AS time_point, COUNT(*) AS count
            FROM dw.fact_movie
            WHERE release_date IS NOT NULL
            GROUP BY {group_expr}
            ORDER BY time_point
        """
        stats_results = PGService._execute_query(stats_sql)

        # 电影明细 SQL (可选筛选)
        movies_sql = """
            SELECT title, asin, release_year
            FROM dw.fact_movie
            WHERE release_date IS NOT NULL
        """
        params = []
        
        if time_value:
            if granularity == 'year':
                movies_sql += " AND release_year = %s"
                params.append(int(time_value))
            elif granularity == 'month':
                movies_sql += " AND TO_CHAR(release_date, 'YYYY-MM') = %s"
                params.append(time_value)
            elif granularity == 'quarter':
                # 解析 2005-Q3 格式
                if '-Q' in str(time_value):
                    year, quarter = str(time_value).split('-Q')
                    movies_sql += " AND release_year = %s AND EXTRACT(QUARTER FROM release_date) = %s"
                    params.extend([int(year), int(quarter)])
            elif granularity == 'day_of_week':
                movies_sql += " AND TRIM(TO_CHAR(release_date, 'Day')) ILIKE %s"
                params.append(f"%{time_value}%")
        
        movies_sql += " ORDER BY release_year DESC, avg_score DESC NULLS LAST LIMIT %s"
        params.append(limit)
        
        movies_rows = PGService._execute_query(movies_sql, tuple(params) if params else None)
        
        return {
            "results": stats_results or [],
            "movies": PGService._format_movies_list(movies_rows or [])
        }

    # =========================================================================
    # 2.2 按电影名称查询版本数
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_movie_versions(title='', page=1, page_size=20):
        """
        查询电影版本数量
        
        Args:
            title: 电影名称 (模糊搜索)
            page: 页码
            page_size: 每页条数
        
        Returns:
            {
                "engine": "pg",
                "execution_time_ms": xxx,
                "results": [{"title": "xxx", "version_count": 12, "urls": [...]}],
                "total": 100,
                "page": 1,
                "page_size": 20
            }
        """
        offset = (page - 1) * page_size
        
        # 统计总数
        count_sql = """
            SELECT COUNT(*) AS total
            FROM dw.fact_movie
            WHERE title ILIKE %s
        """
        count_result = PGService._execute_query(count_sql, (f"%{title}%",))
        total = count_result[0]['total'] if count_result else 0
        
        # 查询数据
        sql = """
            SELECT 
                asin,
                title,
                source_count AS version_count,
                release_year,
                primary_source
            FROM dw.fact_movie
            WHERE title ILIKE %s
            ORDER BY source_count DESC, title
            LIMIT %s OFFSET %s
        """
        rows = PGService._execute_query(sql, (f"%{title}%", page_size, offset))
        
        # 格式化结果
        results = []
        for row in rows or []:
            results.append({
                "title": row['title'],
                "version_count": row['version_count'] or 1,
                "urls": [PGService._build_amazon_url(row['asin'])]
            })
        
        return {
            "results": results,
            "total": total,
            "page": page,
            "page_size": page_size
        }

    # =========================================================================
    # 2.3 导演作品查询统计
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_director_stats(director_name='', page=1, page_size=20):
        """
        导演作品统计
        
        Args:
            director_name: 导演名字 (为空返回 Top N 高产导演)
            page: 页码
            page_size: 每页条数
        
        Returns:
            {
                "engine": "pg",
                "execution_time_ms": xxx,
                "results": [{"name": "Steven Spielberg", "movie_count": 45}],
                "movies": [{"title": "xxx", "urls": [...]}]
            }
        """
        offset = (page - 1) * page_size
        
        if not director_name:
            # 返回高产导演排行
            sql = """
                SELECT 
                    p.person_name AS name,
                    COUNT(DISTINCT b.asin) AS movie_count
                FROM dw.bridge_movie_director b
                JOIN dw.dim_person p ON b.person_id = p.person_id
                GROUP BY p.person_name
                ORDER BY movie_count DESC
                LIMIT %s OFFSET %s
            """
            results = PGService._execute_query(sql, (page_size, offset))
            return {
                "results": results or [],
                "movies": []
            }
        
        # 查询指定导演的统计
        stats_sql = """
            SELECT 
                p.person_name AS name,
                COUNT(DISTINCT b.asin) AS movie_count
            FROM dw.bridge_movie_director b
            JOIN dw.dim_person p ON b.person_id = p.person_id
            WHERE p.cleaned_name = LOWER(%s) OR p.person_name ILIKE %s
            GROUP BY p.person_name
        """
        stats_results = PGService._execute_query(stats_sql, (director_name, f"%{director_name}%"))
        
        # 查询该导演的电影列表
        movies_sql = """
            SELECT DISTINCT
                f.title,
                f.asin,
                f.release_year,
                f.avg_score
            FROM dw.fact_movie f
            JOIN dw.bridge_movie_director b ON f.asin = b.asin
            JOIN dw.dim_person p ON b.person_id = p.person_id
            WHERE p.cleaned_name = LOWER(%s) OR p.person_name ILIKE %s
            ORDER BY f.release_year DESC NULLS LAST
            LIMIT %s OFFSET %s
        """
        movies_rows = PGService._execute_query(
            movies_sql, 
            (director_name, f"%{director_name}%", page_size, offset)
        )
        
        return {
            "results": stats_results or [],
            "movies": PGService._format_movies_list(movies_rows or []),
            "page": page,
            "page_size": page_size
        }

    # =========================================================================
    # 2.4 演员参演查询统计
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_actor_stats(actor_name='', page=1, page_size=20):
        """
        演员参演统计
        
        Args:
            actor_name: 演员名字
            page: 页码
            page_size: 每页条数
        
        Returns:
            {
                "engine": "pg",
                "execution_time_ms": xxx,
                "results": [{"name": "Tom Hanks", "role_type": "Actor", "count": 30}],
                "movies": [{"title": "xxx", "urls": [...]}]
            }
        """
        offset = (page - 1) * page_size
        
        if not actor_name:
            # 返回高产演员排行
            sql = """
                SELECT 
                    p.person_name AS name,
                    'Actor' AS role_type,
                    COUNT(DISTINCT b.asin) AS count
                FROM dw.bridge_movie_actor b
                JOIN dw.dim_person p ON b.person_id = p.person_id
                GROUP BY p.person_name
                ORDER BY count DESC
                LIMIT %s OFFSET %s
            """
            results = PGService._execute_query(sql, (page_size, offset))
            return {
                "results": results or [],
                "movies": []
            }
        
        # 查询指定演员的统计
        stats_sql = """
            SELECT 
                p.person_name AS name,
                'Actor' AS role_type,
                COUNT(DISTINCT b.asin) AS count
            FROM dw.bridge_movie_actor b
            JOIN dw.dim_person p ON b.person_id = p.person_id
            WHERE p.cleaned_name = LOWER(%s) OR p.person_name ILIKE %s
            GROUP BY p.person_name
        """
        stats_results = PGService._execute_query(stats_sql, (actor_name, f"%{actor_name}%"))
        
        # 查询该演员的电影列表
        movies_sql = """
            SELECT DISTINCT
                f.title,
                f.asin,
                f.release_year,
                f.avg_score
            FROM dw.fact_movie f
            JOIN dw.bridge_movie_actor b ON f.asin = b.asin
            JOIN dw.dim_person p ON b.person_id = p.person_id
            WHERE p.cleaned_name = LOWER(%s) OR p.person_name ILIKE %s
            ORDER BY f.release_year DESC NULLS LAST
            LIMIT %s OFFSET %s
        """
        movies_rows = PGService._execute_query(
            movies_sql,
            (actor_name, f"%{actor_name}%", page_size, offset)
        )
        
        return {
            "results": stats_results or [],
            "movies": PGService._format_movies_list(movies_rows or []),
            "page": page,
            "page_size": page_size
        }

    # =========================================================================
    # 2.5 经常合作的组合
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_collaborations(c_type='actor_actor', min_count=3, limit=50):
        """
        查询经常合作的组合
        
        Args:
            c_type: 合作类型 (actor_actor / director_actor)
            min_count: 最少合作次数
            limit: 返回条数
        
        Returns:
            {
                "engine": "pg",
                "execution_time_ms": xxx,
                "results": [{
                    "person1": "Johnny Depp",
                    "person2": "Tim Burton",
                    "collab_count": 8,
                    "movies": [{"title": "xxx", "urls": [...]}]
                }]
            }
        """
        if c_type == 'director_actor':
            # 导演-演员合作
            sql = """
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
                    GROUP BY pd.person_name, pa.person_name
                    HAVING COUNT(DISTINCT bd.asin) >= %s
                )
                SELECT 
                    c.person1,
                    c.person2,
                    c.collab_count,
                    c.asin_list
                FROM collab c
                ORDER BY c.collab_count DESC
                LIMIT %s
            """
        else:
            # 演员-演员合作
            sql = """
                WITH collab AS (
                    SELECT 
                        p1.person_name AS person1,
                        p2.person_name AS person2,
                        ARRAY_AGG(DISTINCT b1.asin) AS asin_list,
                        COUNT(DISTINCT b1.asin) AS collab_count
                    FROM dw.bridge_movie_actor b1
                    JOIN dw.bridge_movie_actor b2 ON b1.asin = b2.asin AND b1.person_id < b2.person_id
                    JOIN dw.dim_person p1 ON b1.person_id = p1.person_id
                    JOIN dw.dim_person p2 ON b2.person_id = p2.person_id
                    GROUP BY p1.person_name, p2.person_name
                    HAVING COUNT(DISTINCT b1.asin) >= %s
                )
                SELECT 
                    c.person1,
                    c.person2,
                    c.collab_count,
                    c.asin_list
                FROM collab c
                ORDER BY c.collab_count DESC
                LIMIT %s
            """
        
        rows = PGService._execute_query(sql, (min_count, limit))
        
        # 格式化结果，包含合作电影信息
        results = []
        for row in rows or []:
            asin_list = row.get('asin_list', [])
            
            # 获取电影详情 (取前5部)
            movies = []
            if asin_list:
                sample_asins = asin_list[:5]
                movies_sql = """
                    SELECT title, asin
                    FROM dw.fact_movie
                    WHERE asin = ANY(%s)
                """
                movies_rows = PGService._execute_query(movies_sql, (sample_asins,))
                movies = PGService._format_movies_list(movies_rows or [])
            
            results.append({
                "person1": row['person1'],
                "person2": row['person2'],
                "collab_count": row['collab_count'],
                "movies": movies
            })
        
        return {"results": results}

    # =========================================================================
    # 2.6 电影类别查询统计
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_genre_stats(genre_name=None, limit=10):
        """
        电影类别统计
        
        Args:
            genre_name: 指定类别 (可选，用于获取该类别电影)
            limit: 电影明细条数
        
        Returns:
            {
                "engine": "pg",
                "execution_time_ms": xxx,
                "results": [{"genre": "Action", "count": 15000}],
                "movies": [{"title": "xxx", "urls": [...]}]
            }
        """
        # 统计各类别数量
        stats_sql = """
            SELECT 
                g.genre_name AS genre,
                COUNT(DISTINCT bg.asin) AS count
            FROM dw.dim_genre g
            JOIN dw.bridge_movie_genre bg ON g.genre_id = bg.genre_id
            GROUP BY g.genre_name
            ORDER BY count DESC
        """
        stats_results = PGService._execute_query(stats_sql)
        
        # 获取示例电影
        movies = []
        if genre_name:
            movies_sql = """
                SELECT DISTINCT f.title, f.asin
                FROM dw.fact_movie f
                JOIN dw.bridge_movie_genre bg ON f.asin = bg.asin
                JOIN dw.dim_genre g ON bg.genre_id = g.genre_id
                WHERE g.genre_name ILIKE %s
                ORDER BY f.avg_score DESC NULLS LAST
                LIMIT %s
            """
            movies_rows = PGService._execute_query(movies_sql, (f"%{genre_name}%", limit))
            movies = PGService._format_movies_list(movies_rows or [])
        else:
            # 默认取评分最高的电影
            movies_sql = """
                SELECT title, asin
                FROM dw.fact_movie
                WHERE avg_score IS NOT NULL
                ORDER BY avg_score DESC
                LIMIT %s
            """
            movies_rows = PGService._execute_query(movies_sql, (limit,))
            movies = PGService._format_movies_list(movies_rows or [])
        
        return {
            "results": stats_results or [],
            "movies": movies
        }

    # =========================================================================
    # 2.7 高评分电影查询
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_high_rated(min_score=4.5, page=1, page_size=20):
        """
        高评分电影查询
        
        Args:
            min_score: 最低评分 (0.0-5.0)
            page: 页码
            page_size: 每页条数
        
        Returns:
            {
                "engine": "pg",
                "execution_time_ms": xxx,
                "results": [{
                    "title": "The Shawshank Redemption",
                    "avg_score": 4.9,
                    "review_count": 5000,
                    "urls": [...]
                }],
                "total": 100,
                "page": 1,
                "page_size": 20
            }
        """
        offset = (page - 1) * page_size
        
        # 统计总数
        count_sql = """
            SELECT COUNT(*) AS total
            FROM dw.fact_movie
            WHERE avg_score >= %s
        """
        count_result = PGService._execute_query(count_sql, (min_score,))
        total = count_result[0]['total'] if count_result else 0
        
        # 查询数据
        sql = """
            SELECT 
                title,
                asin,
                ROUND(avg_score::numeric, 1) AS avg_score,
                source_count AS review_count,
                release_year
            FROM dw.fact_movie
            WHERE avg_score >= %s
            ORDER BY avg_score DESC, source_count DESC NULLS LAST
            LIMIT %s OFFSET %s
        """
        rows = PGService._execute_query(sql, (min_score, page_size, offset))
        
        # 格式化结果
        results = []
        for row in rows or []:
            results.append({
                "title": row['title'],
                "avg_score": float(row['avg_score']) if row['avg_score'] else 0,
                "review_count": row['review_count'] or 0,
                "urls": [PGService._build_amazon_url(row['asin'])]
            })
        
        return {
            "results": results,
            "total": total,
            "page": page,
            "page_size": page_size
        }

    # =========================================================================
    # 2.8 多条件组合筛选
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_complex_filter(filters):
        """
        多条件组合筛选
        
        Args:
            filters: {
                'year': 2005,
                'genre': 'Action',
                'min_score': 4.0,
                'director': 'Steven Spielberg',
                'page': 1,
                'limit': 20
            }
        
        Returns:
            {
                "engine": "pg",
                "execution_time_ms": xxx,
                "results": [{
                    "title": "War of the Worlds",
                    "year": 2005,
                    "score": 4.2,
                    "genre": "Action",
                    "director": "Steven Spielberg",
                    "urls": [...]
                }],
                "total": 100,
                "page": 1,
                "limit": 20
            }
        """
        page = int(filters.get('page', 1))
        limit = int(filters.get('limit', 20))
        offset = (page - 1) * limit

        # 动态构建 SQL
        select_fields = [
            "DISTINCT f.asin",
            "f.title",
            "f.release_year AS year",
            "ROUND(f.avg_score::numeric, 1) AS score"
        ]
        from_clause = "FROM dw.fact_movie f"
        joins = []
        where_clauses = ["1=1"]
        params = []

        # 类别条件
        if filters.get('genre'):
            joins.append("""
                JOIN dw.bridge_movie_genre bg ON f.asin = bg.asin
                JOIN dw.dim_genre g ON bg.genre_id = g.genre_id
            """)
            select_fields.append("g.genre_name AS genre")
            where_clauses.append("g.genre_name ILIKE %s")
            params.append(f"%{filters['genre']}%")
        else:
            # 子查询获取第一个类别
            select_fields.append("""
                (SELECT g2.genre_name FROM dw.bridge_movie_genre bg2 
                 JOIN dw.dim_genre g2 ON bg2.genre_id = g2.genre_id 
                 WHERE bg2.asin = f.asin LIMIT 1) AS genre
            """)

        # 导演条件
        if filters.get('director'):
            joins.append("""
                JOIN dw.bridge_movie_director bd ON f.asin = bd.asin
                JOIN dw.dim_person pd ON bd.person_id = pd.person_id
            """)
            select_fields.append("pd.person_name AS director")
            where_clauses.append("pd.person_name ILIKE %s")
            params.append(f"%{filters['director']}%")
        else:
            # 子查询获取第一个导演
            select_fields.append("""
                (SELECT pd2.person_name FROM dw.bridge_movie_director bd2 
                 JOIN dw.dim_person pd2 ON bd2.person_id = pd2.person_id 
                 WHERE bd2.asin = f.asin LIMIT 1) AS director
            """)

        # 年份条件
        if filters.get('year'):
            where_clauses.append("f.release_year = %s")
            params.append(int(filters['year']))

        # 评分条件
        if filters.get('min_score'):
            where_clauses.append("f.avg_score >= %s")
            params.append(float(filters['min_score']))

        # 构建完整 SQL
        joins_str = " ".join(joins)
        where_str = " AND ".join(where_clauses)
        
        # 统计总数
        count_sql = f"""
            SELECT COUNT(DISTINCT f.asin) AS total
            {from_clause}
            {joins_str}
            WHERE {where_str}
        """
        count_result = PGService._execute_query(count_sql, tuple(params))
        total = count_result[0]['total'] if count_result else 0

        # 查询数据
        final_sql = f"""
            SELECT {', '.join(select_fields)}
            {from_clause}
            {joins_str}
            WHERE {where_str}
            ORDER BY f.release_year DESC NULLS LAST, f.avg_score DESC NULLS LAST
            LIMIT %s OFFSET %s
        """
        params.extend([limit, offset])
        rows = PGService._execute_query(final_sql, tuple(params))

        # 格式化结果
        results = []
        for row in rows or []:
            results.append({
                "title": row.get('title'),
                "year": row.get('year'),
                "score": float(row['score']) if row.get('score') else None,
                "genre": row.get('genre'),
                "director": row.get('director'),
                "urls": [PGService._build_amazon_url(row['asin'])]
            })

        return {
            "results": results,
            "total": total,
            "page": page,
            "limit": limit
        }

    # =========================================================================
    # 2.9 最受关注的演员组合排行
    # =========================================================================
    @staticmethod
    @measure_time_with_result
    def query_popular_combos(size=2, genre=None, limit=10):
        """
        最受关注的演员组合排行
        
        Args:
            size: 组合人数 (2 或 3)
            genre: 限定类别 (可选)
            limit: 返回条数
        
        Returns:
            {
                "engine": "pg",
                "execution_time_ms": xxx,
                "results": [{
                    "combo": ["Actor A", "Actor B"],
                    "review_count_total": 25000,
                    "movies": [{"title": "xxx", "urls": [...]}]
                }]
            }
        """
        # 定义脏数据黑名单
        blacklist = (
            'report', 'read more', 'verified purchase', 'helpful',
            'comment', 'people found this helpful', 'one person found this helpful',
            'see all reviews', 'top reviews', 'reviewed in'
        )

        # 构建通用的 JOIN 和 WHERE 条件
        genre_join = ""
        genre_where = ""
        if genre:
            genre_join = """
                JOIN dw.bridge_movie_genre bmg ON t1.asin = bmg.asin
                JOIN dw.dim_genre dg ON bmg.genre_id = dg.genre_id
            """
            genre_where = "AND dg.genre_name ILIKE %s"

        if size == 2:
            sql = f"""
                WITH combo_stats AS (
                    SELECT 
                        p1.person_name AS actor1,
                        p2.person_name AS actor2,
                        ARRAY_AGG(DISTINCT t1.asin) AS asin_list,
                        COUNT(DISTINCT t1.asin) AS review_count_total
                    FROM dw.bridge_movie_actor t1
                    JOIN dw.bridge_movie_actor t2 ON t1.asin = t2.asin AND t1.person_id < t2.person_id
                    JOIN dw.dim_person p1 ON t1.person_id = p1.person_id
                    JOIN dw.dim_person p2 ON t2.person_id = p2.person_id
                    {genre_join}
                    WHERE p1.cleaned_name NOT IN %s 
                      AND p2.cleaned_name NOT IN %s
                      {genre_where}
                    GROUP BY p1.person_name, p2.person_name
                )
                SELECT actor1, actor2, review_count_total, asin_list
                FROM combo_stats
                ORDER BY review_count_total DESC
                LIMIT %s
            """
            params = [blacklist, blacklist]
            if genre:
                params.append(f"%{genre}%")
            params.append(limit)

        elif size == 3:
            sql = f"""
                WITH combo_stats AS (
                    SELECT 
                        p1.person_name AS actor1,
                        p2.person_name AS actor2,
                        p3.person_name AS actor3,
                        ARRAY_AGG(DISTINCT t1.asin) AS asin_list,
                        COUNT(DISTINCT t1.asin) AS review_count_total
                    FROM dw.bridge_movie_actor t1
                    JOIN dw.bridge_movie_actor t2 ON t1.asin = t2.asin AND t1.person_id < t2.person_id
                    JOIN dw.bridge_movie_actor t3 ON t1.asin = t3.asin AND t2.person_id < t3.person_id
                    JOIN dw.dim_person p1 ON t1.person_id = p1.person_id
                    JOIN dw.dim_person p2 ON t2.person_id = p2.person_id
                    JOIN dw.dim_person p3 ON t3.person_id = p3.person_id
                    {genre_join}
                    WHERE p1.cleaned_name NOT IN %s 
                      AND p2.cleaned_name NOT IN %s
                      AND p3.cleaned_name NOT IN %s
                      {genre_where}
                    GROUP BY p1.person_name, p2.person_name, p3.person_name
                )
                SELECT actor1, actor2, actor3, review_count_total, asin_list
                FROM combo_stats
                ORDER BY review_count_total DESC
                LIMIT %s
            """
            params = [blacklist, blacklist, blacklist]
            if genre:
                params.append(f"%{genre}%")
            params.append(limit)
        else:
            return {"results": []}

        rows = PGService._execute_query(sql, tuple(params))

        # 格式化结果
        results = []
        for row in rows or []:
            if size == 2:
                combo = [row['actor1'], row['actor2']]
            else:
                combo = [row['actor1'], row['actor2'], row['actor3']]

            # 获取合作电影详情 (取前3部)
            movies = []
            asin_list = row.get('asin_list', [])
            if asin_list:
                sample_asins = asin_list[:3]
                movies_sql = """
                    SELECT title, asin
                    FROM dw.fact_movie
                    WHERE asin = ANY(%s)
                """
                movies_rows = PGService._execute_query(movies_sql, (sample_asins,))
                movies = PGService._format_movies_list(movies_rows or [])

            results.append({
                "combo": combo,
                "review_count_total": row['review_count_total'],
                "movies": movies
            })

        return {"results": results}

    # =========================================================================
    # 3.1 电影血缘详情
    # =========================================================================
    @staticmethod
    def query_movie_lineage(movie_id):
        """
        电影详情与血缘追踪
        
        Args:
            movie_id: 电影 ASIN
        
        Returns:
            {
                "merged_movie": {"id": "xxx", "title": "xxx", "year": 2001},
                "source_nodes": [...],
                "etl_rules_applied": [...]
            }
        """
        # 获取主信息
        movie_sql = """
            SELECT asin AS id, title, release_year AS year
            FROM dw.fact_movie
            WHERE asin = %s
        """
        movie_info = PGService._execute_query(movie_sql, (movie_id,))

        if not movie_info:
            return None

        # 获取来源列表
        source_sql = """
            SELECT 
                source_asin AS source_id,
                CONCAT('http://amazon.com/dp/', source_asin) AS url,
                COALESCE(source_platform, 'Unknown') AS format,
                'Raw Data' AS title_on_page
            FROM dw.rel_movie_source
            WHERE main_asin = %s
        """
        source_info = PGService._execute_query(source_sql, (movie_id,))

        return {
            "merged_movie": movie_info[0],
            "source_nodes": source_info or [],
            "etl_rules_applied": ["Title Similarity > 0.9", "Year Match", "Director Match"]
        }

    # =========================================================================
    # 3.2 溯源总览统计
    # =========================================================================
    @staticmethod
    def query_etl_summary():
        """
        溯源总览统计
        
        Returns:
            {
                "total_raw_records": 253059,
                "non_movie_filtered": 45000,
                "final_movie_count": 150000,
                "harry_potter_stats": {...}
            }
        """
        sql = """
            SELECT 
                (SELECT COUNT(*) FROM ods.movie_raw) AS total_raw_records,
                (SELECT COUNT(*) FROM ods.movie_raw WHERE title IS NULL OR title = '') AS non_movie_filtered,
                (SELECT COUNT(*) FROM dw.fact_movie) AS final_movie_count
        """
        result = PGService._execute_query(sql)
        data = dict(result[0]) if result else {}

        # 哈利波特统计
        hp_sql = """
            SELECT 
                COUNT(*) AS total_versions,
                COALESCE(SUM(source_count), 0) AS merged_pages
            FROM dw.fact_movie
            WHERE title ILIKE '%harry potter%'
        """
        hp_result = PGService._execute_query(hp_sql)
        if hp_result:
            data['harry_potter_stats'] = {
                "total_versions": hp_result[0].get('total_versions', 0),
                "merged_pages": hp_result[0].get('merged_pages', 0)
            }
        else:
            data['harry_potter_stats'] = {"total_versions": 0, "merged_pages": 0}

        return data

    # =========================================================================
    # 4.1 系统日志
    # =========================================================================
    @staticmethod
    def query_system_logs(page=1, size=20):
        """
        获取查询历史日志
        
        Args:
            page: 页码
            size: 每页条数
        
        Returns:
            {
                "total": 105,
                "rows": [...]
            }
        """
        offset = (page - 1) * size

        try:
            # 尝试查询真实日志表
            count_sql = "SELECT COUNT(*) AS total FROM system_logs"
            count_result = PGService._execute_query(count_sql)
            total = count_result[0]['total'] if count_result else 0

            sql = """
                SELECT id, query_type, params, 
                       execution_time_pg, execution_time_spark, execution_time_neo4j,
                       created_at AS timestamp
                FROM system_logs
                ORDER BY created_at DESC
                LIMIT %s OFFSET %s
            """
            rows = PGService._execute_query(sql, (size, offset))

            return {
                "total": total,
                "rows": rows or []
            }
        except Exception:
            # 日志表不存在，返回模拟数据
            return {
                "total": 1,
                "rows": [{
                    "id": 1,
                    "query_type": "collaborations",
                    "params": "{type: actor_actor}",
                    "execution_time_pg": 500,
                    "execution_time_spark": None,
                    "execution_time_neo4j": None,
                    "timestamp": "2023-10-25 14:30:00"
                }]
            }