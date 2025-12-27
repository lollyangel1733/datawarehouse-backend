"""
Neo4j Service Layer - 完整实现
电影数据仓库 - Neo4j 图数据库查询服务

优势场景:
- 合作关系查询 (极快)
- 演员组合排行 (快速)
- 关系图谱查询
"""

import time
from neo4j import GraphDatabase
from typing import Dict, List, Optional, Any
import re


def measure_time_with_result(func):
    """装饰器：测量函数执行时间"""
    def wrapper(*args, **kwargs):
        start_time = time.perf_counter()
        result = func(*args, **kwargs)
        end_time = time.perf_counter()
        execution_time_ms = round((end_time - start_time) * 1000, 2)

        if isinstance(result, dict):
            result["engine"] = "neo4j"
            result["execution_time_ms"] = execution_time_ms
            return result

        return {
            "engine": "neo4j",
            "execution_time_ms": execution_time_ms,
            "results": result if result else []
        }
    return wrapper


class Neo4jService:
    """Neo4j 图数据库查询服务类"""

    # 数据库连接配置
    URI = "bolt:/223.6.249.247/localhost:7687"
    USER = "neo4j"
    PASSWORD = "cywxmccy"

    _driver = None

    @classmethod
    def get_driver(cls):
        """获取 Neo4j 驱动（单例模式）"""
        if cls._driver is None:
            cls._driver = GraphDatabase.driver(cls.URI, auth=(cls.USER, cls.PASSWORD))
        return cls._driver

    @classmethod
    def close_driver(cls):
        """关闭驱动连接"""
        if cls._driver:
            cls._driver.close()
            cls._driver = None

    @staticmethod
    def _extract_urls(movie_node) -> List[str]:
        """从电影节点提取 URLs"""
        product_id = movie_node.get('product_id', '')
        if product_id and product_id != 'nan':
            return [f"http://amazon.com/dp/{product_id}"]
        return []

    @staticmethod
    def _parse_release_year(release_date: str) -> Optional[int]:
        """从 release_date 提取年份"""
        if not release_date or release_date == 'nan':
            return None
        # 尝试匹配 YYYY/MM/DD 或 YYYY-MM-DD 格式
        match = re.match(r'(\d{4})', str(release_date))
        if match:
            return int(match.group(1))
        return None

    @staticmethod
    @measure_time_with_result
    def query_by_time(granularity='year', time_value=None, limit=10):
        """
        按时间查询电影数量
        注意: Neo4j 不擅长时间聚合，这是 PG/Spark 的优势场景
        """
        driver = Neo4jService.get_driver()

        with driver.session() as session:
            # 基础查询：根据 granularity 构建不同的 Cypher
            if granularity == 'year':
                if time_value:
                    cypher = """
                    MATCH (m:Movie)
                    WHERE m.release_date CONTAINS $year
                    RETURN count(m) as count, 
                           collect(m)[0..$limit] as movies
                    """
                    result = session.run(cypher, year=str(time_value), limit=limit)
                else:
                    # 返回所有年份统计（需要应用层处理）
                    cypher = """
                    MATCH (m:Movie)
                    WHERE m.release_date IS NOT NULL
                    RETURN m.release_date as date, m.title as title, 
                           m.product_id as product_id
                    ORDER BY date DESC
                    LIMIT $limit
                    """
                    result = session.run(cypher, limit=limit)
            else:
                # 其他粒度暂不支持
                return {
                    "count": 0,
                    "movies": [],
                    "message": f"Neo4j 暂不支持 {granularity} 粒度，建议使用 PG 或 Spark"
                }

            record = result.single()
            if not record:
                return {"count": 0, "movies": []}

            count = record.get('count', 0)
            movies = record.get('movies', [])

            return {
                "count": count,
                "movies": [
                    {
                        "title": m['title'],
                        "urls": Neo4jService._extract_urls(m)
                    }
                    for m in movies
                ]
            }

    @staticmethod
    @measure_time_with_result
    def query_movie_versions(title='', page=1, page_size=20):
        """查询电影版本数"""
        driver = Neo4jService.get_driver()
        skip = (page - 1) * page_size

        with driver.session() as session:
            if title:
                # 模糊搜索
                cypher = """
                MATCH (m:Movie)
                WHERE toLower(m.title) CONTAINS toLower($title)
                WITH m.title as base_title, collect(m) as versions
                RETURN base_title as title, 
                       size(versions) as version_count,
                       [v in versions | v.product_id] as urls
                ORDER BY version_count DESC
                SKIP $skip LIMIT $limit
                """
                result = session.run(cypher, title=title, skip=skip, limit=page_size)
            else:
                # 返回所有电影
                cypher = """
                MATCH (m:Movie)
                WITH m.title as base_title, collect(m) as versions
                RETURN base_title as title,
                       size(versions) as version_count,
                       [v in versions | v.product_id] as urls
                ORDER BY version_count DESC
                SKIP $skip LIMIT $limit
                """
                result = session.run(cypher, skip=skip, limit=page_size)

            movies = []
            total_count = 0
            for record in result:
                total_count += 1
                urls = [f"http://amazon.com/dp/{pid}" for pid in record['urls'] if pid and pid != 'nan']
                movies.append({
                    "title": record['title'],
                    "urls": urls
                })

            return {
                "count": total_count,
                "movies": movies
            }

    @staticmethod
    @measure_time_with_result
    def query_director_stats(director_name='', page=1, page_size=20):
        """
        导演作品统计
        Neo4j 图数据库的优势场景
        """
        driver = Neo4jService.get_driver()
        skip = (page - 1) * page_size

        with driver.session() as session:
            if director_name:
                # 查询特定导演
                cypher = """
                MATCH (d:Person)-[:DIRECTED]->(m:Movie)
                WHERE toLower(d.name) CONTAINS toLower($name)
                WITH d.name as director, collect(m) as movies
                RETURN director,
                       size(movies) as count,
                       [m in movies | {title: m.title, product_id: m.product_id}] as movie_list
                ORDER BY count DESC
                SKIP $skip LIMIT $limit
                """
                result = session.run(cypher, name=director_name, skip=skip, limit=page_size)
            else:
                # 返回 Top 10 高产导演
                cypher = """
                MATCH (d:Person)-[:DIRECTED]->(m:Movie)
                WITH d.name as director, collect(m) as movies
                RETURN director,
                       size(movies) as count,
                       [m in movies | {title: m.title, product_id: m.product_id}][0..10] as movie_list
                ORDER BY count DESC
                LIMIT 10
                """
                result = session.run(cypher)

            records = []
            for record in result:
                movies = [
                    {
                        "title": m['title'],
                        "urls": [f"http://amazon.com/dp/{m['product_id']}"] if m['product_id'] and m['product_id'] != 'nan' else []
                    }
                    for m in record['movie_list']
                ]
                records.append({
                    "director": record['director'],
                    "count": record['count'],
                    "movies": movies
                })

            return {
                "count": len(records),
                "results": records
            }

    @staticmethod
    @measure_time_with_result
    def query_actor_stats(actor_name='', page=1, page_size=20):
        """
        演员主演及参演统计
        Neo4j 图查询优势
        """
        driver = Neo4jService.get_driver()
        skip = (page - 1) * page_size

        with driver.session() as session:
            if not actor_name:
                return {"count": 0, "results": [], "message": "请提供演员名字"}

            # 查询演员出演的电影
            cypher = """
            MATCH (a:Person {name: $name})-[:ACTED_IN]->(m:Movie)
            RETURN a.name as actor,
                   count(m) as movie_count,
                   collect({title: m.title, product_id: m.product_id})[0..$limit] as movies
            """
            result = session.run(cypher, name=actor_name, limit=page_size)

            record = result.single()
            if not record:
                return {"count": 0, "results": [], "message": f"未找到演员: {actor_name}"}

            movies = [
                {
                    "title": m['title'],
                    "urls": [f"http://amazon.com/dp/{m['product_id']}"] if m['product_id'] and m['product_id'] != 'nan' else []
                }
                for m in record['movies']
            ]

            return {
                "count": record['movie_count'],
                "results": [
                    {
                        "name": record['actor'],
                        "role_type": "Actor",  # Neo4j 当前数据没有主演/配角区分
                        "count": record['movie_count']
                    }
                ],
                "movies": movies
            }

    @staticmethod
    @measure_time_with_result
    def query_collaborations(c_type='actor_actor', min_count=3, limit=50):
        """
        经常合作的组合查询
        🔥 Neo4j 图数据库的核心优势场景 - 预期极快 (~35-50ms)
        """
        driver = Neo4jService.get_driver()

        with driver.session() as session:
            if c_type == 'director_actor':
                # 导演-演员合作
                cypher = """
                MATCH (d:Person)-[:DIRECTED]->(m:Movie)<-[:ACTED_IN]-(a:Person)
                WITH d.name as person1, a.name as person2, 
                     collect(DISTINCT m) as movies
                WHERE size(movies) >= $min_count
                RETURN person1, person2, size(movies) as collab_count,
                       [m in movies | {title: m.title, product_id: m.product_id}][0..5] as movie_list
                ORDER BY collab_count DESC
                LIMIT $limit
                """
            elif c_type == 'actor_actor':
                # 演员-演员合作（共同出演）
                cypher = """
                MATCH (a1:Person)-[:ACTED_IN]->(m:Movie)<-[:ACTED_IN]-(a2:Person)
                WHERE id(a1) < id(a2)  // 避免重复
                WITH a1.name as person1, a2.name as person2,
                     collect(DISTINCT m) as movies
                WHERE size(movies) >= $min_count
                RETURN person1, person2, size(movies) as collab_count,
                       [m in movies | {title: m.title, product_id: m.product_id}][0..5] as movie_list
                ORDER BY collab_count DESC
                LIMIT $limit
                """
            else:
                return {"results": [], "message": f"不支持的类型: {c_type}"}

            result = session.run(cypher, min_count=min_count, limit=limit)

            collaborations = []
            for record in result:
                movies = [
                    {
                        "title": m['title'],
                        "urls": [f"http://amazon.com/dp/{m['product_id']}"] if m['product_id'] and m['product_id'] != 'nan' else []
                    }
                    for m in record['movie_list']
                ]
                collaborations.append({
                    "person1": record['person1'],
                    "person2": record['person2'],
                    "collab_count": record['collab_count'],
                    "movies": movies
                })

            return {"results": collaborations}

    @staticmethod
    @measure_time_with_result
    def query_genre_stats(genre_name=None, limit=10):
        """
        电影类别统计
        注意: Neo4j 不擅长聚合统计，建议使用 PG/Spark
        """
        driver = Neo4jService.get_driver()

        with driver.session() as session:
            if genre_name:
                cypher = """
                MATCH (m:Movie)
                WHERE toLower(m.category) CONTAINS toLower($genre)
                RETURN count(m) as count,
                       collect(m)[0..$limit] as movies
                """
                result = session.run(cypher, genre=genre_name, limit=limit)
            else:
                # 返回所有类别统计
                cypher = """
                MATCH (m:Movie)
                WHERE m.category IS NOT NULL AND m.category <> 'nan'
                WITH m.category as genre, collect(m)[0..$limit] as movies
                RETURN genre, size(movies) as count, movies
                ORDER BY count DESC
                LIMIT 20
                """
                result = session.run(cypher, limit=limit)

            records = []
            for record in result:
                movies = [
                    {
                        "title": m['title'],
                        "urls": Neo4jService._extract_urls(m)
                    }
                    for m in record.get('movies', [])
                ]
                records.append({
                    "genre": record.get('genre', genre_name),
                    "count": record['count'],
                    "movies": movies
                })

            return {"count": len(records), "results": records}

    @staticmethod
    @measure_time_with_result
    def query_high_rated(min_score=4.5, page=1, page_size=20):
        """
        高评分电影查询
        注意: Neo4j 不擅长评分聚合，建议使用 PG/Spark
        """
        driver = Neo4jService.get_driver()
        skip = (page - 1) * page_size

        with driver.session() as session:
            cypher = """
            MATCH (m:Movie)
            WHERE m.rating >= $min_score
            RETURN m.title as title,
                   m.rating as avg_score,
                   m.product_id as product_id,
                   0 as positive_review_count  // Neo4j 当前数据无评论数
            ORDER BY avg_score DESC, title
            SKIP $skip LIMIT $limit
            """
            result = session.run(cypher, min_score=min_score, skip=skip, limit=page_size)

            movies = []
            for record in result:
                movies.append({
                    "title": record['title'],
                    "avg_score": record['avg_score'],
                    "positive_review_count": record['positive_review_count'],
                    "urls": [f"http://amazon.com/dp/{record['product_id']}"] if record['product_id'] and record['product_id'] != 'nan' else []
                })

            return {"results": movies}

    @staticmethod
    @measure_time_with_result
    def query_complex_filter(filters: Dict[str, Any]):
        """
        多条件组合筛选
        Neo4j 支持但不是最优选择，建议使用 PG/Spark
        """
        driver = Neo4jService.get_driver()

        # 构建动态查询条件
        conditions = []
        params = {}

        if filters.get('year'):
            conditions.append("m.release_date CONTAINS $year")
            params['year'] = str(filters['year'])

        if filters.get('genre'):
            conditions.append("toLower(m.category) CONTAINS toLower($genre)")
            params['genre'] = filters['genre']

        if filters.get('min_score'):
            conditions.append("m.rating >= $min_score")
            params['min_score'] = float(filters['min_score'])

        # 构建 Cypher 查询
        with driver.session() as session:
            where_clause = " AND ".join(conditions) if conditions else "1=1"

            # 处理导演和演员过滤
            if filters.get('director'):
                cypher = f"""
                MATCH (d:Person)-[:DIRECTED]->(m:Movie)
                WHERE {where_clause}
                      AND toLower(d.name) CONTAINS toLower($director)
                """
                params['director'] = filters['director']
            elif filters.get('actor'):
                cypher = f"""
                MATCH (a:Person)-[:ACTED_IN]->(m:Movie)
                WHERE {where_clause}
                      AND toLower(a.name) CONTAINS toLower($actor)
                """
                params['actor'] = filters['actor']
            else:
                cypher = f"""
                MATCH (m:Movie)
                WHERE {where_clause}
                """

            # 添加返回和排序
            cypher += """
            RETURN DISTINCT m.title as title,
                   m.release_date as year,
                   m.rating as score,
                   m.category as genre,
                   m.product_id as product_id
            ORDER BY score DESC NULLS LAST, title
            LIMIT $limit
            """
            params['limit'] = filters.get('limit', 10)

            result = session.run(cypher, **params)

            movies = []
            for record in result:
                movies.append({
                    "title": record['title'],
                    "year": record['year'],
                    "score": record['score'],
                    "genre": record['genre'],
                    "urls": [f"http://amazon.com/dp/{record['product_id']}"] if record['product_id'] and record['product_id'] != 'nan' else []
                })

            return {"results": movies}

    @staticmethod
    @measure_time_with_result
    def query_popular_combos(size=2, genre=None, limit=10):
        """
        最受关注的演员组合排行
        🔥 Neo4j 图数据库的优势场景 - 预期快速 (~80ms)
        """
        driver = Neo4jService.get_driver()

        with driver.session() as session:
            if size == 2:
                # 两人组合
                if genre:
                    cypher = """
                    MATCH (a1:Person)-[:ACTED_IN]->(m:Movie)<-[:ACTED_IN]-(a2:Person)
                    WHERE id(a1) < id(a2)
                          AND toLower(m.category) CONTAINS toLower($genre)
                    WITH [a1.name, a2.name] as combo,
                         collect(DISTINCT m) as movies
                    RETURN combo,
                           size(movies) as review_count_total,
                           [m in movies | {title: m.title, product_id: m.product_id}][0..5] as movie_list
                    ORDER BY review_count_total DESC
                    LIMIT $limit
                    """
                    result = session.run(cypher, genre=genre, limit=limit)
                else:
                    cypher = """
                    MATCH (a1:Person)-[:ACTED_IN]->(m:Movie)<-[:ACTED_IN]-(a2:Person)
                    WHERE id(a1) < id(a2)
                    WITH [a1.name, a2.name] as combo,
                         collect(DISTINCT m) as movies
                    RETURN combo,
                           size(movies) as review_count_total,
                           [m in movies | {title: m.title, product_id: m.product_id}][0..5] as movie_list
                    ORDER BY review_count_total DESC
                    LIMIT $limit
                    """
                    result = session.run(cypher, limit=limit)

            elif size == 3:
                # 三人组合
                if genre:
                    cypher = """
                    MATCH (a1:Person)-[:ACTED_IN]->(m:Movie)<-[:ACTED_IN]-(a2:Person),
                          (a2)-[:ACTED_IN]->(m)<-[:ACTED_IN]-(a3:Person)
                    WHERE id(a1) < id(a2) AND id(a2) < id(a3)
                          AND toLower(m.category) CONTAINS toLower($genre)
                    WITH [a1.name, a2.name, a3.name] as combo,
                         collect(DISTINCT m) as movies
                    RETURN combo,
                           size(movies) as review_count_total,
                           [m in movies | {title: m.title, product_id: m.product_id}][0..3] as movie_list
                    ORDER BY review_count_total DESC
                    LIMIT $limit
                    """
                    result = session.run(cypher, genre=genre, limit=limit)
                else:
                    cypher = """
                    MATCH (a1:Person)-[:ACTED_IN]->(m:Movie)<-[:ACTED_IN]-(a2:Person),
                          (a2)-[:ACTED_IN]->(m)<-[:ACTED_IN]-(a3:Person)
                    WHERE id(a1) < id(a2) AND id(a2) < id(a3)
                    WITH [a1.name, a2.name, a3.name] as combo,
                         collect(DISTINCT m) as movies
                    RETURN combo,
                           size(movies) as review_count_total,
                           [m in movies | {title: m.title, product_id: m.product_id}][0..3] as movie_list
                    ORDER BY review_count_total DESC
                    LIMIT $limit
                    """
                    result = session.run(cypher, limit=limit)
            else:
                return {"results": [], "message": "只支持 size=2 或 size=3"}

            combos = []
            for record in result:
                movies = [
                    {
                        "title": m['title'],
                        "urls": [f"http://amazon.com/dp/{m['product_id']}"] if m['product_id'] and m['product_id'] != 'nan' else []
                    }
                    for m in record['movie_list']
                ]
                combos.append({
                    "combo": record['combo'],
                    "review_count_total": record['review_count_total'],
                    "movies": movies
                })

            return {"results": combos}


# 使用示例
if __name__ == "__main__":
    # 测试连接
    try:
        service = Neo4jService()

        # 测试合作关系查询（Neo4j 优势）
        print("=" * 60)
        print("测试 1: 导演-演员合作关系")
        result = service.query_collaborations(c_type='director_actor', min_count=2, limit=5)
        print(f"执行时间: {result['execution_time_ms']} ms")
        print(f"结果数: {len(result['results'])}")

        # 测试演员组合
        print("\n" + "=" * 60)
        print("测试 2: 演员组合排行")
        result = service.query_popular_combos(size=2, limit=5)
        print(f"执行时间: {result['execution_time_ms']} ms")
        print(f"结果数: {len(result['results'])}")

        # 测试导演统计
        print("\n" + "=" * 60)
        print("测试 3: 高产导演")
        result = service.query_director_stats()
        print(f"执行时间: {result['execution_time_ms']} ms")
        print(f"结果数: {result['count']}")

    except Exception as e:
        print(f"测试失败: {e}")
        import traceback
        traceback.print_exc()
    finally:
        Neo4jService.close_driver()