# 真实场景示例

先启动服务器：`PYTHONPATH=src python3 -m mini_redis --appendonly yes`
再运行任意示例：`PYTHONPATH=src python3 examples/cache.py`

| 示例 | 场景 | 用到的功能 |
| --- | --- | --- |
| `cache.py` | 接口结果缓存 + 验证码过期 | SET EX / GET / TTL |
| `rate_limit.py` | 接口限流（每分钟最多 N 次） | INCR + EXPIRE 原子计数 |
| `leaderboard.py` | 游戏排行榜 | Sorted Set ZADD/ZREVRANGE |
| `queue.py` | 任务队列（生产者/消费者） | List RPUSH/LPOP |
| `pubsub.py` | 实时消息推送 | SUBSCRIBE/PUBLISH |
