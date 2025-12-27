# app/utils/logger.py
import functools
import time
import json
from typing import Dict, Any

def log_execution_time(query_type: str, engine: str):
    """
    通用查询执行时间记录装饰器
    Args:
        query_type: 查询类型，如 'movies_by_time', 'director_works' 等
        engine: 执行引擎，'pg', 'spark', 'neo4j'
    """
    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            start_time = time.time()
            
            try:
                # 执行原方法
                result = func(*args, **kwargs)
                execution_time = int((time.time() - start_time) * 1000)  # 转换为毫秒
                
                # 记录日志到数据库
                _log_to_database(query_type, engine, execution_time, kwargs)
                
                return result
                
            except Exception as e:
                # 即使出错也记录执行时间
                execution_time = int((time.time() - start_time) * 1000)
                _log_to_database(f"{query_type}_ERROR", engine, execution_time, kwargs, str(e))
                raise
                
        return wrapper
    return decorator

def _log_to_database(query_type: str, engine: str, execution_time: int, params: Dict, error: str = None):
    """将执行日志写入数据库"""
    try:
        from app.services.pg_service import PGService
        
        # 构造参数字符串
        params_str = json.dumps(params, ensure_ascii=False) if params else "{}"
        if error:
            query_type = f"{query_type} | ERROR: {error}"
        
        # 根据引擎类型设置对应字段
        time_fields = {
            'execution_time_pg': execution_time if engine == 'pg' else None,
            'execution_time_spark': execution_time if engine == 'spark' else None,
            'execution_time_neo4j': execution_time if engine == 'neo4j' else None
        }
        
        # 调用 PGService 记录日志
        PGService.log_query_execution(query_type, params_str, **time_fields)
        
    except Exception as log_error:
        # 日志记录失败不应影响主业务
        print(f"日志记录失败: {log_error}")