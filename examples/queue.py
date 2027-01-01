"""任务队列：生产者往里放任务，消费者按顺序取。"""
from mini_redis.client import Client

r = Client()
r.delete("jobs")
for job in ["发邮件", "生成报表", "压缩图片"]:
    r.rpush("jobs", job)
print("队列长度:", r.execute("LLEN", "jobs"))
while (job := r.lpop("jobs")) is not None:
    print("处理任务:", job.decode())
print("队列已空")
