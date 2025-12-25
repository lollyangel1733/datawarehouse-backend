import pandas as pd
import os

# ================= 配置路径 =================
INPUT_CSV = r"C:\data\products_movies_only1.csv"
OUTPUT_FILE = r"C:\data\movies.parquet"


def convert_with_pandas():
    print(f"开始转换...")

    if not os.path.exists(INPUT_CSV):
        print(f"错误: 找不到文件 {INPUT_CSV}")
        return

    try:
        print(f"读取 CSV: {INPUT_CSV}")
        df = pd.read_csv(INPUT_CSV, encoding="utf-8-sig")

        # 清洗列名
        df.columns = [
            c.strip().replace(" ", "_").replace("(", "").replace(")", "")
            for c in df.columns
        ]

        print(f"读取成功: {len(df)} 行")

        # 写入 Parquet
        print(f"正在保存到: {OUTPUT_FILE}")
        # index=False 表示不把 pandas 的索引(0,1,2...)存进去，节省空间
        df.to_parquet(OUTPUT_FILE, engine="pyarrow", index=False)

        print("转换成功！")
        print(f"你的文件现在位于: {OUTPUT_FILE}")

    except Exception as e:
        print(f"错误: {e}")


if __name__ == "__main__":
    convert_with_pandas()
