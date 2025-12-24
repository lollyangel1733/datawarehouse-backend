import pandas as pd
from sqlalchemy import create_engine, text, types
import time

# ✅ 修正：连接 movie 数据库
DB_URI = 'postgresql+psycopg2://postgres:0000@223.6.249.247:5432/movie'
CSV_PATH = r'D:\Grade Three\MovieWarehouse\data\movies_final.csv'

# 你确认过的正确映射
COLUMN_MAPPING = {
    'product_id': 'asin',
    'title': 'title',
    'rating': 'avg_score',
    'directors': 'director_raw',
    'actors': 'actors_raw',
    'category': 'genres_raw',
    'release_date': 'release_date',
    # 'release_year': 'release_year', # 原始数据已删除此列
    'format': 'edition_info',
    'runtime_minutes': 'runtime_minutes',
    'language': 'language',
    'mpaa_rating': 'mpaa_rating',
    'source_product_ids': 'merged_from',
    'merged_count': 'merged_count',
    'source': 'source',
    'imdb_tconst': 'imdb_id'
}

def fix_import_movie_db():
    print(f"🚀 连接数据库: movie ...")
    
    engine = create_engine(DB_URI)
    
    # 1. 确保 Schema 存在，并清理旧表
    try:
        with engine.connect() as conn:
            conn.execute(text("CREATE SCHEMA IF NOT EXISTS ods;"))
            # 删掉旧表，防止结构冲突
            conn.execute(text("DROP TABLE IF EXISTS ods.movie_raw;"))
            conn.commit()
            print("🗑️ 旧表 ods.movie_raw 已清理")
    except Exception as e:
        print(f"⚠️ 初始化警告: {e}")

    # 2. 读取数据
    print("📖 读取 CSV...")
    # dtype=str 强制所有列先按字符串读，防止混合类型报错，后面再转
    df = pd.read_csv(CSV_PATH, encoding='utf-8-sig', dtype=str)
    
    # 3. 映射列名
    cols_to_keep = [col for col in COLUMN_MAPPING.keys() if col in df.columns]
    df = df[cols_to_keep]
    df.rename(columns=COLUMN_MAPPING, inplace=True)
    
    # 4. 类型转换 (可选，为了数据库更规范)
    # 将数值型字段从字符串转回数字，无法转换的变为 NaN (None)
    df['avg_score'] = pd.to_numeric(df['avg_score'], errors='coerce')
    df['merged_count'] = pd.to_numeric(df['merged_count'], errors='coerce')
    df['runtime_minutes'] = pd.to_numeric(df['runtime_minutes'], errors='coerce')
    
    # 填充空值为 None (SQL NULL)
    df = df.where(pd.notnull(df), None)

    print(f"✅ 准备写入 {len(df)} 行，包含列: {df.columns.tolist()}")

    # 5. 写入 (使用 replace 模式自动建表)
    print("💾 正在写入数据库...")
    start = time.time()
    
    try:
        df.to_sql(
            name='movie_raw',
            con=engine,
            schema='ods',
            if_exists='replace', # 关键：自动根据 DF 结构建表
            index=False,
            chunksize=2000,      # 适当增大分块
            dtype={
                # 显式告诉数据库这些列是数字，其他默认 Text
                'avg_score': types.Numeric(3, 1),
                'merged_count': types.Integer(),
                'runtime_minutes': types.Numeric(10, 2)
            }
        )
        duration = time.time() - start
        print(f"🎉 成功导入！耗时 {duration:.2f}秒")
        
    except Exception as e:
        print(f"❌ 写入失败: {e}")
        # 如果是连接问题，这里会显示
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    fix_import_movie_db()