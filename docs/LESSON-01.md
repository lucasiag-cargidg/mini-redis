# 第一课：一条命令的旅程

目标：看懂 `SET name neo` 从客户端出发、到服务器存好数据、再返回 `OK`
的完整过程。只记住一条主线：

```
客户端字节 ──▶ resp.decode() ──▶ store.execute() ──▶ resp.encode() ──▶ 客户端
              翻译成命令          真正干活            翻译回字节
```

## 1. 客户端发来的不是一句话，而是一串有格式的字节

`SET name neo` 在网络上传输时是这样的（RESP 协议）：

```
*3\r\n      ← 一共 3 个词
$3\r\nSET\r\n   ← 第 1 个词，长 3 字节
$4\r\nname\r\n  ← 第 2 个词，长 4 字节
$3\r\nneo\r\n   ← 第 3 个词，长 3 字节
```

为什么要报长度？因为网络只传字节流，没有天然边界。提前报长度，
服务器就知道每个词到哪结束，值里含空格/换行也不会搞混。

## 2. 服务器的主循环（server.py）

每个连接进来，服务器就循环做三件事：

```python
while True:
    command = decode(self.rfile)      # 读并翻译一条命令
    reply = self.store.execute(command)  # 执行
    self.wfile.write(encode(reply))   # 把结果翻译回字节发出去
```

`rfile` 是「收件箱」，`wfile` 是「发件箱」。
多个客户端同时连接时，每个连接有自己的线程（thread），互不阻塞。

## 3. 翻译官（resp.py）

`decode()` 先读第一个字节判断类型：

- `*` 数组：后面是元素个数，然后逐个递归解码
- `$` 字符串：后面是长度，照着长度读那么多字节
- `+` 简单字符串、`-` 错误、`:` 整数

解码完，`SET name neo` 变成了 Python 列表 `[b"SET", b"name", b"neo"]`。
带 `b` 前缀的是 bytes（原始字节），不是 str（文字）——网络传的都是字节。

## 4. 真正干活的地方（store.py）

数据的本体就是一个字典，外加一张过期时间表：

```python
self._data = {}      # {b"name": b"neo"}
self._expires = {}   # {b"code": 截止时间}
self._lock = threading.Lock()  # 防止多个线程同时改字典
```

`execute()` 拿命令名找到对应的方法：`SET` → `cmd_set()`。
`cmd_set` 本质就一句 `self._data[key] = value`，其余代码都在处理
`EX/PX/NX/XX` 这些可选参数和错误情况。

**锁（lock）**：两个客户端同时 `INCR visits` 时，如果不加锁，
可能都读到 1、都写回 2，结果少加了一次。锁保证同一时刻
只有一个线程在执行命令——这就是「原子性」。

## 5. 回复也要翻译

`cmd_set` 返回 `SimpleString("OK")`，`encode()` 把它变成 `+OK\r\n` 发回去。
`GET name` 返回 `b"neo"`，编码成 `$3\r\nneo\r\n`；
键不存在返回 `None`，编码成 `$-1\r\n`（RESP 的空值）。

## 小练习

1. 手写 `GET name` 的 RESP 字节串。
2. 如果值是 `hello world`（带空格），为什么 RESP 不会搞混？
3. `INCR` 为什么必须加锁，而 `GET` 理论上可以不加？
