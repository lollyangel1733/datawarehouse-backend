from flask import Flask
from flasgger import Swagger

def create_app():
    app = Flask(__name__)
    
    # 配置 Swagger 信息
    app.config['SWAGGER'] = {
        'title': 'Movie DW Benchmark API',
        'uiversion': 3,
        'description': 'ETL 作业：PG vs Spark vs Neo4j 性能对比接口'
    }
    Swagger(app)

    # 注册蓝图 (路由)
    from app.controllers.query_api import query_bp
    app.register_blueprint(query_bp, url_prefix='/api')

    return app