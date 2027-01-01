"""接口限流：同一用户 60 秒内最多请求 5 次。"""
from mini_redis.client import Client

r = Client()

def allow(user: str, limit: int = 5, window: int = 60) -> bool:
    key = f"ratelimit:{user}"
    count = r.incr(key)          # 原子自增，多线程/多进程也不会算错
    if count == 1:
        r.expire(key, window)    # 第一次请求时开启时间窗口
    return count <= limit

for i in range(1, 8):
    print(f"第 {i} 次请求:", "放行" if allow("alice") else "被限流 (429)")
