import time
from functools import wraps

def measure_time(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        start_time = time.time()
        result = func(*args, **kwargs)
        end_time = time.time()
        
        # 如果返回是字典（标准格式），注入耗时
        if isinstance(result, dict):
            result['execution_time_ms'] = round((end_time - start_time) * 1000, 2)
        return result
    return wrapper