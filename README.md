# 管道写端交接排查（pipe hand-off inspector）

光谱仪导出程序写完报告后，报告管道的写端经 Unix 域套接字（`SCM_RIGHTS`）
交给辅助进程；入库端只看到“正文已到、但一直没有 EOF”，因此一直等下去。
这个网页把交接过程拆成三步，逐步放行，并把每一步**实测**到的状态展示出来。

## 结构

| 路径 | 内容 |
| --- | --- |
| `sample/report_writer.c` | 本地 Linux ELF 样例：写一行 `B07 OK`，把管道写端经套接字交给辅助进程，随后关闭自己的副本并退出 |
| `sample/fd_helper.c` | 辅助进程：监听 Unix 域套接字接收写端；未领取前描述符停留在套接字接收队列里（在途），领取后由其持有写端，可随时关闭 |
| `web/app.py` | 网页服务与实验编排；状态全部来自 `/proc` 实测 |
| `web/static/` | 页面（HTML/CSS/JS），无外部依赖 |
| `tests/test_api.py` | 端到端测试，按与页面相同的 API 驱动并断言实测语义 |
| `tests/test_lifecycle.py` | 生命周期/双标签竞态测试：新建实验时旧进程、管道两端（含在途写端）必须全部回收，旧请求被拒绝 |
| `Dockerfile` / `docker-compose.yml` | 容器化启动 |

## 启动

```sh
docker compose up --build
# 打开 http://localhost:8080/
```

容器分两阶段：`gcc:12-bookworm` 编译样例，`debian:bookworm-slim` 运行
网页服务；运行时只带 Python 与编译好的两个 ELF，无需在宿主机装编译器。

本机直接运行：

```sh
make -C sample            # 编译样例，生成 sample/report_writer 与 sample/fd_helper
PORT=8080 python3 web/app.py
```

## 页面上的操作

* **新建实验**：启动一个辅助进程，准备一次交接。
* **① 放行并交出写端**：创建管道，启动样例 ELF；它写入 `B07 OK`、用
  `SCM_RIGHTS` 把写端送上套接字、关闭自己的副本并退出。此时套接字里有一个
  **未被领取**的描述符：页面上显示“**在途**”。
* **② 辅助进程领取**：辅助进程真正 `recvmsg` 领取描述符。页面列出**实际
  持有写端**的进程号和描述符（`/proc/PID/fd` + `fdinfo` 实测，只读端不计，
  单独列在“被排除的只读端”里）。
* **③ 关闭持有的写端**：辅助进程关闭写端，入库端读到 EOF，页面显示“完成”。
* **一次跑完并回看**：连续执行三步，每步都会留下当时的实测快照，可逐条回看。

入库端面板显示的是入库线程**实际读到的正文**。收齐整行后字节计数与“收齐
整行”会变为是，但只要还没读到 EOF，状态仍是“等待”；只有读到 EOF 才显示
“完成”。

## 实测方式

* **写端持有者**：扫描所有 `/proc/PID/fd`，找到指向同一 `pipe:[inode]`
  的描述符，再用 `fdinfo` 的 `flags` 低两位区分读端/写端，只把写端计入
  持有者。
* **在途**：辅助进程的控制协议 `PEEK` 用 `FIONREAD` 检查交接套接字的
  接收队列是否还有未领取的字节（`SCM_RIGHTS` 附带 2 字节负载），有则说明
  描述符在套接字中、尚无进程持有。
* **入库端正文 / EOF**：服务自己就是入库端，读取线程把读到的字节和 EOF
  记录下来；关闭步骤会等待该线程真正读到 EOF 才判定完成。

## 控制协议（辅助进程）

`SOCK_STREAM`，每行一条命令，回一行 JSON：

```
PING   -> {"pong":true}
PEEK   -> {"queued":bool,"readable":N,"held":N,"connected":bool,...}
RECV   -> {"received":1,"fd":N,"sender_pid":N} 或 {"received":0,...}
STAT   -> {"held":[{"fd":N,"sender_pid":N}...],"count":N}
DRAIN  -> {"drained":N}
QUIT   -> {"drained":N}，随后退出
```

## HTTP API

```
POST   /api/sessions                      新建实验
GET    /api/sessions/{id}                 当前状态（含实时快照与各步快照）
POST   /api/sessions/{id}/steps/release   ①
POST   /api/sessions/{id}/steps/claim     ②
POST   /api/sessions/{id}/steps/close     ③
POST   /api/sessions/{id}/run             一次跑完
DELETE /api/sessions/{id}                 清理
GET    /api/health
```

顺序错误返回 409，且不会改变已记录的状态。

### 多标签与实验切换

服务一次只保留最近的实验，但允许两个页面同时操作（一页放行/导出，另一页新建
实验）。新建实验（`POST /api/sessions`）会先把上一个实验**同步**拆除，成功响应
返回时保证：

* 旧的 `report_writer` 样例进程已退出并被回收（不留僵尸进程）；
* 旧管道的**两端**全部释放——包括还停留在交接套接字接收队列里、尚未领取的
  “在途”写端（关闭辅助进程的交接套接字即丢弃该描述符）；拆除会用 `/proc`
  扫描确认系统内已无任何进程持有该 inode；
* 服务自身的读端与样例进程的 `stderr` 管道也都关闭，不向后续实验泄漏描述符。

切换之后，任何仍携带旧实验 id 的请求都不会再启动样例进程或打开管道：

* 变更类请求（`steps/*`、`run`）返回 `409`，读取类请求（`GET`）返回 `404`，
  响应体的 `error` 字段统一提示“原实验已结束”；
* 拆除与每一步操作由同一把生命周期锁串行化：在途请求要么在拆除前正常跑完，
  要么看到结束标记被直接拒绝，二者不会交错。

新实验仍可正常放行、领取、关闭，API 路径与响应字段保持不变。

## 测试

```sh
make -C sample test     # 或 python3 tests/test_api.py
```

测试会自行编译样例、启动服务，并在断言中使用独立于服务的 `/proc` 扫描
交叉验证“谁持有写端”。

## 说明

* 服务只需自身及其子进程的 `/proc`，Compose 中不启用特权模式、不挂载宿主机
  路径。
* 一次只保留最近的实验；新建实验会先清理上一次的辅助进程与管道。
