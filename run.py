"""
Movie Warehouse Application Entry Point
电影数据仓库应用启动入口

使用方法:
    python run.py

Swagger 文档访问:
    http://localhost:8080/docs/
"""

from app import create_app

app = create_app()

if __name__ == '__main__':
    print("=" * 60)
    print("电影数据仓库 API 服务启动中...")
    print("=" * 60)
    print(f"API 文档地址: http://localhost:8080/docs/")
    print(f"API 基础路径: http://localhost:8080/api/v1")
    print("=" * 60)
    
    app.run(
        host='0.0.0.0',
        port=8080,
        debug=True
    )