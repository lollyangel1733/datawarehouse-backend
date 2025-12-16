from app.utils.timer import measure_time

class SparkService:
    @staticmethod
    @measure_time
    def query_by_time(year, quarter=None):
        # TODO: Member B 在这里写 PySpark 代码
        return {"data": "Spark 结果待实现", "engine": "Spark"}