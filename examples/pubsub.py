"""实时推送：一个终端订阅，另一个发布（本示例用两个连接演示）。"""
import threading
import time
from mini_redis.client import Client
from mini_redis.resp import decode

subscriber = Client()
subscriber.execute("SUBSCRIBE", "news")  # 已在 execute 里读了订阅确认

def listen():
    for _ in range(2):
        msg = decode(subscriber._file)
        print("收到推送:", [p.decode() if isinstance(p, bytes) else p for p in msg])

threading.Thread(target=listen, daemon=True).start()
time.sleep(0.2)
publisher = Client()
publisher.publish("news", "系统将于今晚 2 点维护")
publisher.publish("news", "新版本已发布")
time.sleep(0.5)
