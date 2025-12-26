import sys
import os

# --- 1. 检查依赖库 ---
try:
    import pandas as pd
    import pyarrow

    print(f"[环境检查] Pandas 版本: {pd.__version__}")
    print(f"[环境检查] PyArrow 版本: {pyarrow.__version__}")
except ImportError as e:
    print(f"\n严重错误: 缺少必要的库。请运行以下命令安装:\n")
    print(f"   pip install pandas pyarrow\n")
    print(f"详细错误: {e}")
    sys.exit(1)

# ================= 配置路径 =================
# 确保这里的文件名和你的真实文件一致
INPUT_CSV = r"C:\data\reviews_movies_only.csv"
OUTPUT_FILE = r"C:\data\reviews.parquet"


def convert_reviews_to_parquet():
    print(f"\n开始执行转换任务...")
    print(f"   - 输入文件: {INPUT_CSV}")
    print(f"   - 输出文件: {OUTPUT_FILE}")

    # --- 2. 检查输入文件是否存在 ---
    if not os.path.exists(INPUT_CSV):
        print(f"\n错误: 找不到输入文件！")
        print(f"   请确认路径是否正确: {INPUT_CSV}")
        return

    # --- 3. 检查并创建输出目录 ---
    output_dir = os.path.dirname(OUTPUT_FILE)
    if not os.path.exists(output_dir):
        try:
            os.makedirs(output_dir)
            print(f"   - 创建输出目录: {output_dir}")
        except Exception as e:
            print(f"错误: 无法创建输出目录 {output_dir}")
            print(f"   原因: {e}")
            return

    try:
        # --- 4. 读取 CSV ---
        print(f"正在读取 CSV ...")

        # 针对表头: product_id,user_id,score,summary
        df = pd.read_csv(
            INPUT_CSV,
            encoding="utf-8-sig",
            on_bad_lines="skip",
            usecols=["product_id", "score"],
            dtype={"product_id": str, "score": float},
        )

        row_count = len(df)
        print(f"读取成功: 共 {row_count} 行")

        if row_count == 0:
            print("警告: CSV 文件是空的！")
            return

        # --- 5. 数据清洗 ---
        df.columns = [c.strip() for c in df.columns]

        # 如果有大写 Product_Id，统一转小写
        df.rename(columns=lambda x: x.lower(), inplace=True)

        # 再次确认数据类型,处理可能的 NaN
        df["score"] = df["score"].fillna(0.0)
        df["product_id"] = df["product_id"].fillna("unknown")

        print(f"   - 数据预览:\n{df.head(3)}")

        # --- 6. 写入 Parquet ---
        print(f"正在保存到 Parquet...")
        df.to_parquet(OUTPUT_FILE, engine="pyarrow", index=False)

        # --- 7. 验证结果 ---
        if os.path.exists(OUTPUT_FILE):
            file_size = os.path.getsize(OUTPUT_FILE) / (1024 * 1024)
            print(f"\n转换成功！")
            print(f"文件生成于: {OUTPUT_FILE}")
            print(f"文件大小: {file_size:.2f} MB")
        else:
            print(f"\n错误: 写文件过程似乎完成了，但没找到输出文件。")

    except Exception as e:
        print(f"\n发生未预期的错误:")
        print(f"==============================")
        import traceback

        traceback.print_exc()
        print(f"==============================")


if __name__ == "__main__":
    convert_reviews_to_parquet()
