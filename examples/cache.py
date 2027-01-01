"""缓存 + 验证码：Redis 最常见的两种用法。"""
import time
from mini_redis.client import Client

r = Client()

# 1) 接口缓存：第一次查数据库并缓存 60 秒，之后直接读缓存
def get_user(user_id):
    cached = r.get(f"user:{user_id}")
    if cached:
        print("命中缓存:", cached.decode())
        return cached
    print("查数据库... (慢)")
    data = f'{{"id": {user_id}, "name": "neo"}}'.encode()
    r.set(f"user:{user_id}", data, ex=60)
    return data

get_user(1)
get_user(1)  # 第二次走缓存

# 2) 验证码：存 3 秒（真实场景 60 秒），过期自动消失
r.set("sms:13800000000", "123456", ex=3)
print("验证码:", r.get("sms:13800000000"), "剩余秒数:", r.ttl("sms:13800000000"))
time.sleep(3.2)
print("3 秒后验证码:", r.get("sms:13800000000"), "(已过期)")
