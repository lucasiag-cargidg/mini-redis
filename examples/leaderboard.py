"""游戏排行榜：Sorted Set 按分数自动排序。"""
from mini_redis.client import Client

r = Client()
r.delete("leaderboard")
for name, score in [("alice", 1200), ("bob", 950), ("carol", 1500), ("dave", 800)]:
    r.zadd("leaderboard", score, name)
r.execute("ZINCRBY", "leaderboard", 400, "bob")  # bob 又赢了一局

print("排行榜 TOP 3:")
flat = r.zrevrange("leaderboard", 0, 2, withscores=True)
for rank, (name, score) in enumerate(zip(flat[::2], flat[1::2]), 1):
    print(f"  {rank}. {name.decode()}  {score.decode()} 分")
