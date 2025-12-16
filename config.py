import os

class Config:
    # PostgreSQL 配置
    PG_HOST = os.getenv('PG_HOST', '223.6.249.247') # 默认连服务器
    PG_PORT = '5432'
    PG_USER = 'postgres'
    PG_PASS = '0000'
    PG_DB = 'postgres'

    # Neo4j 配置
    NEO_URI = "http://223.6.249.247:7474" # 注意：Bolt端口通常是7687，HTTP是7474 http://223.6.249.247:7474
    NEO_USER = "neo4j"
    NEO_PASS = "0000"