from app import create_app

app = create_app()

if __name__ == '__main__':
    # 开启 debug 模式，修改代码自动重启
    app.run(host='0.0.0.0', port=5000, debug=True)