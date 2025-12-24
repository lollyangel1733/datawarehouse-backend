from flask import Flask
from flasgger import Swagger

def create_app():
    app = Flask(__name__)
    
    # Swagger 配置
    swagger_config = {
        "headers": [],
        "specs": [
            {
                "endpoint": "apispec",
                "route": "/apispec.json",
            }
        ],
        "static_url_path": "/flasgger_static",
        "swagger_ui": True,
        "specs_route": "/docs/"
    }
    
    swagger_template = {
        "info": {
            "title": "电影数据仓库 API",
            "version": "1.0.0",
        },
        "basePath": "/api/v1",
    }
    
    Swagger(app, config=swagger_config, template=swagger_template)
    
    # 注意这里改成从 app 文件夹导入
    from app.controllers.query_api import query_bp
    app.register_blueprint(query_bp, url_prefix='/api/v1')
    
    return app