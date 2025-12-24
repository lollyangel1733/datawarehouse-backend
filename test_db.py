# test_db.py
import sys
import os

# 1. 确保能找到 app 模块 (将当前目录加入路径)
sys.path.append(os.getcwd())

try:
    from app.services.pg_service import PGService
    print("✅ 模块导入成功")
except ImportError as e:
    print(f"❌ 模块导入失败: {e}")
    print("请确保你在项目根目录下运行此脚本，且 app/services/__init__.py 存在")
    sys.exit(1)

def run_tests():
    print("----------- 开始数据库连接测试 -----------")
    
    # 测试 1: 简单的时间统计
    try:
        print("\n1. 测试 query_by_time (按年统计)...")
        res = PGService.query_by_time(granularity='year')
        if res:
            print(f"   成功! 返回了 {len(res)} 行数据。前2行: {res[:2]}")
        else:
            print("   成功，但返回为空 (数据库可能没数据)")
    except Exception as e:
        print(f"❌ 失败: {e}")

    # 测试 2: 复杂筛选 (带分页)
    try:
        print("\n2. 测试 query_complex_filter (复杂筛选)...")
        filters = {
            'year': 2005,
            'limit': 5,
            'page': 1
        }
        res = PGService.query_complex_filter(filters)
        print(f"   成功! 返回结果: {res}")
    except Exception as e:
        print(f"❌ 失败: {e}")

    # 测试 3: 演员组合 (最复杂的 SQL)
    try:
        print("\n3. 测试 query_popular_combos (演员组合)...")
        res = PGService.query_popular_combos(size=2, limit=3)
        print(f"   成功! 前3名组合: {res}")
    except Exception as e:
        print(f"❌ 失败: {e}")

if __name__ == "__main__":
    run_tests()