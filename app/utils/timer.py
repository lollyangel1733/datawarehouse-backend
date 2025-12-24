"""
Timer Utility
计时工具模块

提供函数执行时间测量的装饰器
"""

import time
from functools import wraps


def measure_time(func):
    """
    装饰器：测量函数执行时间
    
    注意：此装饰器仅用于向后兼容，
    推荐使用 pg_service 中的 measure_time_with_result 装饰器，
    它会将时间信息整合到返回结果中。
    
    用法:
        @measure_time
        def my_function():
            # do something
            return result
    """
    @wraps(func)
    def wrapper(*args, **kwargs):
        start_time = time.perf_counter()
        result = func(*args, **kwargs)
        end_time = time.perf_counter()
        execution_time_ms = round((end_time - start_time) * 1000, 2)
        
        # 打印执行时间（用于调试）
        print(f"[Timer] {func.__name__} executed in {execution_time_ms}ms")
        
        return result
    return wrapper


class Timer:
    """
    上下文管理器形式的计时器
    
    用法:
        with Timer("my_operation") as t:
            # do something
        print(f"执行时间: {t.elapsed_ms}ms")
    """
    
    def __init__(self, name="Operation"):
        self.name = name
        self.start_time = None
        self.end_time = None
        self.elapsed_ms = 0
    
    def __enter__(self):
        self.start_time = time.perf_counter()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.end_time = time.perf_counter()
        self.elapsed_ms = round((self.end_time - self.start_time) * 1000, 2)
        print(f"[Timer] {self.name} completed in {self.elapsed_ms}ms")
        return False