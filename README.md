# 115秒传助手

监控本地目录，把文件**秒传**到 115 网盘：能秒传就秒传（不耗上传带宽），不能秒传时可选真实上传。

自带 WebUI（默认端口 `9191`）：扫码授权、多目录监控、状态查看、日志排查全在网页里完成。

当前版本 **v1.11**（页面右上角的版本标签，可用来确认容器是否真的更新了）。

---

## 功能

| 能力 | 说明 |
|---|---|
| 115 扫码登录 | 走 115 开放平台设备码授权，token 自动续期 |
| 秒传 | 只验证已有内容，不占上行带宽 |
| 真实上传 | 可选开关，不能秒传时走 OSS 分片上传 |
| 多任务监控 | 多组「本地目录 → 115 目录」，各自独立开关 |
| 保持目录结构 | 本地子目录原样建到 115，同名目录自动合并 |
| 三种触发 | 下载器完成通知 / 文件变化事件 / 每天定时扫描 |
| 整种子完成才处理 | 一个种子内还有文件没下完时，先跳过整个种子 |
| 种子自动清理 | 整种子秒传完成并删掉本地文件后，延迟若干秒从下载器移除种子，避免列表里全是报错的种子 |
| 通知 | 企业微信（纯文本）、CMS 增量同步（可按任务关） |
| 日志 | 写文件并自动轮转，网页可看、可过滤、可下载 |
| 文件记录 | 按处理时间倒序分页展示（默认 30 条/页），成功会显示完成时间 |
| 深色模式 | 自动跟随系统，也可手动切白天/夜间 |

---

## 快速开始

### 1. docker-compose.yml

```yaml
services:
  u115-rapid:
    image: ghcr.io/celestial520/115-rapid-upload:latest
    # build: .                        # 想自己编译就注释掉上面这行、打开这行
    container_name: u115-rapid
    restart: unless-stopped
    ports:
      - "9191:9191"
    environment:
      TZ: Asia/Shanghai
      DATA_DIR: /config
    volumes:
      - ./config:/config
      - /volume1/media/已整理:/watch     # ← 改成你的媒体库目录（MP 整理后的）
      - /volume1/download:/9kg           # ← 改成你的下载目录（不需要可删）
```

### 2. 启动

```bash
mkdir -p /volume1/docker/115-rapid && cd /volume1/docker/115-rapid
# 把上面的 compose 存成 docker-compose.yml
docker compose up -d
```

打开 `http://你的NAS地址:9191`。

### 3. 登录

默认账号 **admin**，密码 **admin**。登录后到「设置 → 账号密码」改掉。

### 4. 配三件事

1. 右上角 **扫码登录 115**（手机 115 App 扫，二维码约 2 分钟有效）
2. **设置 → 监控任务** 加一条或多条：

   | 任务名 | 本地监控目录 | 115 目标目录 | 启用 | 保留 | CMS |
   |---|---|---|---|---|---|
   | 媒体库 | `/watch` | `/电影` | ☑ | ☐ | ☑ |
   | 下载 | `/9kg` | `/下载` | ☑ | ☑ | ☐ |

   「本地监控目录」点 **浏览**，弹窗顶部会自动列出 compose 挂进来的目录，点一下即可。
3. 保存 → 点 **立即运行一次** 验证链路

---

## 监控任务的两个勾选

- **保留**（保留源文件）：秒传成功后**不删本地文件**。下载目录建议勾上——文件还要做种、还要被 MP 整理，删了下游就断了。媒体库不勾，秒传完就删。
- **CMS**：秒传成功后**通知 CMS 做增量同步**。只有真正入库的目录才勾（比如 `/watch`）；下载目录一般**不勾**，免得 CMS 扫到中转文件。

---

## 触发方式

不做周期性扫盘，只有三种触发：

| 优先级 | 触发 | 场景 |
|---|---|---|
| 1 | **下载器监控** | Transmission 任务完成，立即处理该种子的文件 |
| 2 | **文件变化事件**（inotify） | 目录里出现新文件（MP 整理移入、手动拷贝） |
| 3 | **每天定时扫描** | 兜底，默认每天 09:00 一次，也顺手重试上次失败的 |

三种触发都按**路径归属**分发：文件落在哪条任务的 `watch_dir` 里，就按那条任务的目标目录去秒传。所以任意监控目录都同时受三种触发覆盖。

MP 整理完成后把文件移进 `/watch`，靠的就是第 2 种（文件变化事件）——**不需要再装 MP 插件**。

### 种子内多个文件时，会等全部下完

一个种子里有多个文件（比如一部剧的若干集），只要还有文件在下，**整个种子都先跳过**——
哪怕其中几集已经下完，也不会先传，等全部下完再整批处理。

实现方式：轮询 Transmission 拿到还在下载的种子路径，这些路径下的文件一律不处理；
种子完成（`percentDone == 1`）时，才把整批文件一起交给秒传流程。

> 这个能力依赖「下载器监控」开着（它需要知道哪些种子还没下完）。
> 只靠 `.part` 后缀和每日扫描，无法判断同目录里其他文件是否还在下载。

### 正在写入的文件不会被误传

1. 下载器只认已完成任务
2. 文件事件和每日扫描会检查「文件写入静置」（默认 30 秒）+ 连续两次大小/时间一致
3. `.part` / `.!qB` / `.crdownload` / `.aria2` 等临时后缀直接跳过

### 被拦截的文件多久重试一次

115 上暂时没有相同内容时会「拦截」，等资源齐了才能秒传。默认 **每 120 分钟**自动核实一次（「设置 → 基础 → 秒传重试间隔」），不用等到第二天。填 0 关闭，退回只在每日扫描时重试。

重试沿用同一套限流（每轮上限、上传间隔、风控冷却），不会因为补跑而触发 405。**重试失败不发通知**，只有重试终于成功时才发，避免刷屏。文件状态页会显示每个被拦截文件的下次核实时间。

### 「本地找不到，检查路径映射」到底是谁的问题

工具现在会区分两种情况，不再一律报映射错误：

| 现象 | 含义 | 怎么办 |
|---|---|---|
| 提示「上级目录也不存在」 | 映射的**目标目录**在容器里根本没有，映射配错了 | 检查「本容器路径」是否写对 |
| 提示「种子内容已不存在」 | 映射是对的，但这个种子的文件已被 MP 移走、或已秒传后被删 | 无需处理，种子会被自动忽略；开了「自动移除种子」还会顺手清掉 |

第二种就是"总是挂着红字"的元凶：TR 里的种子还在，但文件早就被处理掉了，工具每轮去一个已删除的目录找，自然永远找不到。

### 秒传完成后自动移除种子

秒传是"复制"，但本地源文件会被删掉（除非任务勾了「保留」）。下载器那边种子还在，检查文件缺失就会变成**错误状态**，列表里全是红叉。

打开「设置 → 下载器监控 → 整个种子秒传完成后，自动从下载器移除种子」，助手会：

1. 只有当这个种子的**所有文件**都秒传成功、且源文件确实被删掉时，才开始计时（默认 300 秒）
2. 到点调用 `torrent-remove`，`delete-local-data=false`——只从列表移除种子，不碰任何文件
3. 移除失败（比如 hash 已不存在）会退到 1 分钟后再试
4. 队列写在 `state.json` 的 `tr_remove` 里，重启不丢；设置页显示「待移除种子 N 个：xxx（128 秒后）」

**有三条保护**：种子里任何一个文件失败就不移除；任务勾了「保留源文件」就不移除（还要做种）；总开关关掉就不移除。

### 为什么一次导入几百个文件，不会卡住

限流（每轮最多 N 个）以前有个坑：剩下的要等到第二天的定时扫描，而且候选列表里混着大量已传完的老文件，每轮配额都被它们吃掉、真正没传的永远轮不到——表现就是「每天只处理 10 个，日志还写着处理 0 个文件」。

v1.6 起：

- 全量扫描**只列还没传过的文件**（已 done 且大小/修改时间没变的直接跳过）
- 超出每轮限额的进「续跑队列」，主循环每隔几十秒接着跑一批，**当天就能传完**，不用等第二天
- 设置页会显示「还有 N 个文件在排队上传」

### 上传节奏 / 防 115 风控（405）

文件传得多、请求太密集时，115 会返回 405 / 429 触发风控。「设置 → 高级 → 上传节奏」提供三档控制：

| 设置 | 默认 | 作用 |
|---|---|---|
| 每轮最多处理文件数 | 10 | 一轮扫描最多传 10 个，剩下的下一轮继续。等价于 CloudDrive2 的「最大上传任务数」——本工具是串行上传，并发数没有意义，改为限制单轮批量 |
| 上传间隔（秒） | 10 | 相邻两个文件之间至少等 10 秒，对应 CloudDrive2 的「上传延迟」，直接压低请求速率。填 0 不限速 |
| 风控冷却（分钟） | 30 | 一旦 115 返回 429/405，暂停所有上传 30 分钟，到点自动恢复；冷却期内的文件留着，恢复后继续传，**不算失败、不消耗重试** |

冷却状态写在 `/config/state.json` 的 `risk` 字段，重启容器不清零；设置页底部实时显示「⚠ 115 风控冷却中，剩余 X 分后恢复」或「上次风控 …，已恢复上传」。

> 115 官方明确禁止高并发和自动化规避行为。这三个值是保守默认值；如果你的网络和目标目录一直稳定，可以把间隔调小，但不建议设成 0。

### 什么时候该关掉「文件变化实时触发」

监控目录在 **SMB / NFS 网络共享**上时，远端变化不会通知给容器，inotify 收不到。
这时可以关掉它，只靠「下载器监控 + 每天定时扫描」。

---

## 目录结构会原样搬到 115

```
本地 /watch                        115 目标 /电影
├── 蜘蛛侠/第一季/第一集.mkv   →   /电影/蜘蛛侠/第一季/第一集.mkv
├── 蜘蛛侠/第一季/第二集.mkv   →   /电影/蜘蛛侠/第一季/第二集.mkv
└── 蜘蛛侠/第二季/第一集.mkv   →   /电影/蜘蛛侠/第二季/第一集.mkv
```

第二天本地又多一集，只会补进**已存在的** `/电影/蜘蛛侠/第一季/`，目录自动合并，不会重复建也不会重复传。

---

## 115 授权

「设置 → 高级 → client_id」默认用的是 MoviePilot 在 115 开放平台注册的公开应用，
所以手机扫码页会显示「MoviePilot」——**本工具不依赖 MP 运行**，MP 卸载也不影响已授权的 token。

想用自己的应用名：到 [open.115.com](https://open.115.com/) 申请应用，把 client_id 填进去，重新扫码。

### 可直接使用的公开 client_id

115 开放平台上各应用登记的 client_id 是公开的应用编号（**不是密钥**），可以直接粘到
「设置 → 高级 → client_id」里换个扫码显示名。换完**必须重新扫码授权**——token 是按 client_id 签发的，
换了 client_id 旧 token 就失效了。应用 Secret 本工具用不到，也不需要填。

| client_id | 应用名称 |
|---|---|
| 100197847 | MoviePilot（本工具当前默认值） |
| 100196807 | MoviePilot-v2 |
| 100195313 | CloudDrive2 |
| 100195161 | SenPlayer |
| 100195137 | VidHub |
| 100195145 | Filebar |
| 100195175 | 芝杜 |
| 100195135 | 爆米花 |
| 100195129 | 飞牛 |
| 100195123 | Doge |
| 100195125 | 多珀媒体播放器 |
| 100195127 | 蒙太奇播放器 |
| 100195131 | 腾飞Webos |
| 100195133 | 恒星播放器 |
| 100195139 | 艾索洛HIFI播放器 |
| 100195141 | 纵道软件 |
| 100195143 | 云上生活 |
| 100195147 | CineUltra |
| 100195149 | DS Cloud |
| 100195151 | PurePhoto |
| 100195153 | BoxPlayer |
| 100195155 | Conflux Player |
| 100195157 | 大学生资源网 |
| 100195159 | media saber |

> 如果某个 client_id 扫码报「应用不存在」或授权失败，说明 115 那边已经把它下架了，换一个或自己申请即可。

---

## 通知

### 企业微信

| 配置 | 去哪拿 |
|---|---|
| 企业 ID（corpid） | 企业微信后台 → 我的企业 → 企业ID |
| 应用 Secret | 应用管理 → 自建应用 → Secret |
| 应用 AgentId | 同一个页面 |
| 代理地址 | 可选。2022-06-20 后创建的自建应用常需要，填了就替换 API host |
| 接收人 | `@all` 或成员账号（多个用 `\|` 分隔） |

消息固定用**纯文本**（markdown 在微信端不渲染，会提示"暂不支持此消息类型"）。
填完可点「发送测试消息」验证。

消息长这样：

```
115秒传助手：5 个文件已入库
【已秒传成功 5 个】
· 蜘蛛侠/第一季/第一集.mkv  （2.10GB）
· 蜘蛛侠/第一季/第二集.mkv  （2.05GB）

【暂不能秒传 1 个】明天 09:00 扫描时再试
· 蜘蛛侠/第一季/第三集.mkv
```

### CMS

秒传成功后调用：

```
GET {CMS地址}/api/sync/lift_by_token?token={CMS_API_TOKEN}&type={lift_sync|auto_organize}
```

只有「勾了 CMS」的任务有成功文件时才会调用一次。CMS 需 0.3.5.11 以上（[文档](https://wiki.cmscc.cc)）。

### CMS 通知合并间隔（默认 5 分钟）

CMS 是扫目录型接口，短时间连续触发会互相打断、导致漏整理。所以「设置 → 清理与通知 → CMS 通知合并间隔」默认 5 分钟：

- 第一次秒传成功 → **立刻**通知一次
- 5 分钟内又有成功文件 → **不发**，记下这次触发
- 攒到 5 分钟 → 自动补发一次，后来的文件同样被整理到
- 发送失败会留着，下个间隔重试，不会因网络抖动丢掉

状态记在 `/config/notify_gate.json`，重建容器不清零。设置页底部会实时显示「CMS 已合并 1 次触发，约 2 分 48 秒后补发」。

**只影响 CMS**：秒传本身、企业微信通知、下载器轮询都不受这个间隔限制。填 0 关闭。

---

## 不能秒传时要不要真的上传

默认**只做秒传**，不能秒传就拦着等下次（不占上行带宽）。

打开「不能秒传时改为真实上传」后：

```
能秒传   → 秒传
不能秒传 → 走 115 的 OSS 分片上传，把文件真传上去
```

链路：`/open/upload/init` → `/open/upload/get_token`（STS）→ `/open/upload/resume` →
OSS `InitiateMultipart` → `UploadPart` → `Complete` + `x-oss-callback`。
分片最小 16MB、目标 96 片（2GB 约 32MB/片）。

> 一部 20GB 的电影会实打实占用 20GB 上行带宽。为了省带宽就保持关闭。

---

## 日志

| 位置 | 说明 |
|---|---|
| `/config/logs/app.log` | 当前日志（宿主机 `./config/logs/`） |
| `app.log.1~3` | 历史日志，单个 5MB 轮转，保留 3 份 |
| 网页「日志」页 | 看最近 200~2000 行，可过滤、可下载 |

记录内容：启动摘要、登录成败、设置保存、**每个文件的秒传成功/拦截/失败**、
触发来源、下载器轮询与未匹配原因、企业微信与 **CMS 通知结果**。

常用过滤关键字：`ERROR`、`WARNING`、`[秒传]`、`[CMS]`、`[通知]`。

> 日志不会记录 115 token、API Key、企业微信 secret、下载器密码。

---

## 常见问题

**Q：一直"暂不能秒传"是不是坏了？**
不是。秒传命中取决于 115 上有没有完全相同的内容。新资源第一次基本失败，等有人传过（或你自己传过），下次扫描就会命中。

**Q：MP 整理进 `/watch` 后要等多久？**
开了「文件变化实时触发」就是秒级（静置 30 秒后处理）；没开就等每天定时扫描。

**Q：下载目录里的文件被删了，影响做种吗？**
会。所以下载目录那条任务要勾「保留」。

**Q：`/9kg` 这种自定义挂载能被识别吗？**
能，但要手动加一条任务。挂载 ≠ 监控——compose 只是把目录放进容器，助手不会自动扫。

**Q：网页打不开 / 二维码不出来？**
检查端口映射；二维码依赖 `passportapi.115.com`、`qrcodeapi.115.com`，容器要能访问外网。

**Q：忘记网页密码了？**

```bash
docker compose exec u115-rapid rm -f /config/auth.json
docker compose restart
```

恢复成 `admin / admin`。

**Q：企业微信报 60020？**
服务器出口 IP 不在应用可信 IP 里。把 IP 加进后台白名单，或填代理地址。

---

## 构建与发行

```bash
# 用现成镜像
docker compose pull && docker compose up -d

# 自己编译
git clone https://github.com/celestial520/115-rapid-upload
cd 115-rapid-upload
# compose 里注释掉 image、打开 build: .
docker compose up -d --build
```

镜像 `ghcr.io/celestial520/115-rapid-upload:latest`（linux/amd64 + linux/arm64），
推 `main` 或打 `v*` tag 会自动构建（`.github/workflows/docker.yml`）。

---

## 数据目录

| 路径 | 内容 |
|---|---|
| `/config/settings.json` | 所有设置 |
| `/config/115_token.json` | 115 授权 token |
| `/config/state.json` | 文件处理记录、已处理的下载任务 |
| `/config/auth.json` | 网页账号（PBKDF2 加盐，无明文密码） |
| `/config/logs/` | 运行日志 |

备份迁移把 `/config` 整个拷走即可。

## 架构与开发指南（面向维护者 / AI 接手）

本节梳理项目的代码结构、核心数据流、线程与锁约束，以及测试发布流程，方便后续维护者或 AI 快速接手。

### 1. 目录结构与模块职责

| 路径 | 职责 | 关键符号 / 接口 |
|---|---|---|
| `app/main.py` | FastAPI 控制台、鉴权中间件、生命周期管理、HTTP API | `APP_VERSION`、`lifespan`、`auth_guard`、`/api/status`、`/api/settings`、`/api/run`、`/api/115/*`、`/api/files`、`/api/logs` |
| `app/worker.py` | 后台调度核心（主循环 `scanner`、`watchfiles` 监听线程、Transmission 轮询线程）、秒传/续跑/重试/风控冷却/种子延迟清理 | `Worker`、`run_once`、`_process`、`_flush_events`、`_poll_transmission`、`_flush_torrent_removals`、`status_snapshot` |
| `app/u115.py` | 115 开放平台客户端（PKCE 扫码授权、token 续期、目录解析/创建、秒传 init 与二次认证、真实上传调度） | `U115Client`、`U115Error`、`U115RiskError`、`access_token`、`request`、`resolve_dir`、`ensure_dir`、`rapid_upload`、`real_upload` |
| `app/oss.py` | 阿里云 OSS V1 签名分片上传客户端（无 `oss2` 依赖，含分片重试与 HTTP 203 回调检验） | `OssMultipart`、`OssError`、`init_multipart`、`upload_part`、`complete` |
| `app/notify.py` | 企业微信纯文本推送（token 缓存与 40014/42001 重试、UTF-8 字节截断）+ CMS 增量同步防抖节流门 | `send_wecom`、`request_cms`、`flush_pending`、`notify_gate_info`、`trigger_cms`、`notify_batch` |
| `app/config.py` | 配置清洗、默认项、原子落盘（`.tmp` + `os.replace`） | `DATA_DIR`、`DEFAULTS`、`load_settings`、`save_settings`、`load_state`、`save_state`、`load_token`、`save_token` |
| `app/auth.py` | WebUI 登录认证（PBKDF2-HMAC-SHA256 加盐哈希 + HMAC-SHA256 签名 Cookie） | `Auth`、`verify`、`change_password`、`issue_token`、`check_token` |
| `app/logger.py` | 统一日志（5MB × 3 轮转文件 + stdout，按流式 `deque` 尾部读取） | `setup_logging`、`get_logger`、`tail` |
| `app/templates/index.html` | 单页控制台（状态卡片、分页文件记录、动态配置表单、目录选择器、115 扫码弹窗、日志查看器、主题切换） | `refresh`、`loadFiles`、`syncTasksFromDom`、`syncMapsFromDom`、`pollQr`、`esc` |
| `app/templates/login.html` | 登录页（支持系统深浅色模式自适应） | `/api/login` 表单提交 |
| `tests/test_app.py` | 标准库 `unittest` 单元测试（覆盖版本、Auth、Notify/CMS/WeCom、OSS、U115、Worker 调度与并发边界） | `TestCoreVersionAndAuth`、`TestNotify`、`TestOssAndU115`、`TestWorker` |
| `Dockerfile` | Python 3.12-slim 镜像构建，构建期执行 `py_compile` 校验 `app/` 全量语法 | `python -c "... py_compile.compile ..."` |
| `.github/workflows/docker.yml` | CI/CD 工作流：`test`（`compileall` + `unittest`）通过后才执行 `docker` 多架构镜像构建并推至 GHCR | `jobs.test` → `jobs.docker` |

### 2. 核心处理流水线

```text
触发源：
  1) Transmission 轮询 (_poll_transmission) ──▶ _forced (source="tr")
  2) watchfiles 事件 (_start_watcher)      ──▶ _pending ──▶ _flush_events (source="event")
  3) 每日定时 / 拦截核实 / 手动 / 续跑队列   ──▶ run_once(source="daily"|"retry"|"manual"|"backlog")
         │
         ▼
  Worker.run_once()
    ├─ 前置检查：115 授权、启用任务、风控冷却 (_risk_ready)
    ├─ 逐任务解析根目录 CID (ensure_dir；遇 429/405 进冷却并将未处理文件入 _backlog)
    ├─ 候选遍历：限额 max_files_per_run（超出入 _backlog）；仅实际处理返回结果时计入限额与间隔
    ▼
  Worker._process()
    ├─ 检查稳定期 & 远端同名文件（必须存在 fs 且大小完全一致）
    ├─ 计算全量 SHA1 + 前 128MB preid
    ├─ U115Client.rapid_upload()（支持 700/701 二次 SHA1 校验；目录失效自动清缓存重建重试）
    │    ├─ 命中 ──▶ status="done"，按任务/全局开关决定是否删本地源文件
    │    └─ 未命中 ──▶ 若开启 real_upload 则走 U115Client.real_upload() + OssMultipart
    │                  否则记 status="held" 等待重试间隔或次日扫描
    ▼
  收尾：更新 tr_progress（整种子删本地完成后排入 tr_remove_queue）→ notify_batch() → _persist()
```

### 3. 并发线程与锁约束（修改代码前必读）

运行期存在 4 类线程：`scanner`（主调度循环）、`watcher`（`watchfiles` 文件监听）、`tr-poller`（Transmission RPC 轮询）、FastAPI/Uvicorn 请求线程。

| 锁对象 | 保护的数据 | 关键约束（防死锁） |
|---|---|---|
| `Worker._run_lock` | `running_scan` 状态切换 | 仅用于互斥进入 `run_once` 扫描标志 |
| `Worker._lock` | `state`、`self._backlog`、`_tr_remove_queue`、`_tr_progress`、`_tr_file_hash`、`tr_state["missing"]`/`["stale"]`/`["completed"]`/`["removed"]`、`risk_state`、`last_run_at`、`last_results` | **严禁在持有 `Worker._lock` 时调用 `self._persist()`**（`_persist()` 内部会获取 `Worker._lock`） |
| `Worker._tr_lock` | `_tr_session`、`tr_state["connected"]`/`["error"]`/`["last_poll"]` | `_tr_rpc` 内部持有，不嵌套 `Worker._lock` |
| `Worker._pending_lock` | `self._pending`、`self._pending_sig` | 供 `watcher` 与主循环安全交换文件事件 |
| `Worker._forced_lock` | `self._forced`、`self._forced_src` | 供 `tr-poller` 与主循环安全交换已完成种子文件 |
| `config._lock` | `settings.json` / `state.json` / `115_token.json` 原子写盘 | 所有落盘统一走 `_atomic_write()` |
| `U115Client._token_lock` / `_qr_lock` | `self._token`（含刷新续期）/ `self._qr_state` | 避免并发请求同时触发 `refreshToken` |
| `notify._gate_lock` / `_wecom_token_lock` | `notify_gate.json` / `_wecom_token_cache` | 保证 CMS 节流门与企微 token 缓存线程安全 |
| `Auth._lock` | `auth.json` 读写与改密 | 改密通过内部 `_load_unlocked()` 避免重入死锁 |

### 4. 持久化数据目录（`/config`）

| 路径 | 内容 | 备注 |
|---|---|---|
| `/config/settings.json` | WebUI 配置（任务列表、下载器、通知、风控节奏等） | 启动/保存时经过 `sanitize()` 清洗 |
| `/config/115_token.json` | 115 开放平台 `access_token` / `refresh_token` | 写入后自动尝试设 `0o600` 权限 |
| `/config/state.json` | 文件状态记录（上限 2000 条）、`tr_done`（上限 5000 条）、`tr_remove`、`risk`、`last_daily_scan`、`last_results` | 原子写入（`.tmp` + `os.replace`） |
| `/config/notify_gate.json` | CMS 合并节流门状态（`last`、`pending`、`last_error`、`error_at`） | 容器重启不丢待补发状态 |
| `/config/auth.json` | Web 登录账号、PBKDF2 盐值/迭代次数/哈希、Cookie 签名密钥 | 删掉重启即恢复 `admin / admin` |
| `/config/logs/app.log` | 运行日志（`app.log.1~3` 轮转，单文件 5MB） | 严禁写入任何密钥或 token |

### 5. 本地校验与 CI/CD 门禁

```bash
# 1. 语法与字节码检查
python -m compileall -q -f app tests

# 2. 运行全部单元测试（使用临时 DATA_DIR，不污染本地 /config）
DATA_DIR=/tmp/u115-test-config python -m unittest discover -s tests -v
```

- 每次推送 `main` 或打 `v*` tag 会自动触发 `.github/workflows/docker.yml`：先运行 `test` job（`compileall` + `unittest`），全部通过后再运行 `docker` job 构建 `linux/amd64` + `linux/arm64` 镜像并推送到 `ghcr.io`。
- `Dockerfile` 在构建镜像阶段也会执行全量 `py_compile`，杜绝语法/缩进错误进入镜像。

---

## 更新日志

### v1.11
#### 秒传 SHA1 稳定性与 115 规范修复（`app/worker.py`、`app/u115.py`）
- **算哈希前后双校验防读半成品**：`_hash_pair()` 读盘前后采集 `st_size` 与 `st_mtime_ns` 并核对累计读取字节数，任一变化立即抛出 `_FileUnstableError`、放弃脏结果并放回队列等待静默，防止正在写入或刷盘中的文件算出错乱 SHA1 或被误标为完成。
- **纳秒级 `mtime_ns` 缓存与自动作废旧缓存**：事件去抖、`record` 缓存判定及 `_already_done()` 全面升级支持纳秒级 `mtime_ns`（向下兼容仅含 `mtime` 的旧记录），新增 `HASH_VER = 2` 自动作废旧版 128MB/小写缓存并重算。
- **修正 `preid` 为前 128KB 大写 SHA1**：将 `PREID_SIZE` 从 `128MB` 修正为符合 115 开放平台规范的 `128KB`（`128 * 1024`），并在 `_hash_pair()` 与 `u115.py` (`rapid_upload` / `real_upload`) 中统一输出大写 `sha1` / `preid`。
- **上报秒传日志打印完整 SHA1 / preid**：调用 `rapid_upload` 前记录 `rel_posix`、`size`、`mtime_ns`、完整 `sha1` 与 `preid`，便于对照排查。

### v1.10
#### 调度、风控与并发修复（`app/worker.py`、`app/main.py`）
- **修复事件触发空跑根目录校验**：`run_once()` 处理局部事件/下载完成触发时，跳过 `event_files` 为空的任务，不再无谓调用 `ensure_dir` 检查 115 目录。
- **修复风控冷却判定时机与多任务漏重排**：将 `self._risk_remain() > 0` 检查前移到 `ensure_dir` 调用之前；当 `ensure_dir` 触发 `U115RiskError` 或任务循环遇到停止信号时，不再直接 `break` 丢弃后续任务的 `event_files` 或全量扫描候选文件，而是将剩余待处理文件完整回收入队（`_pending` / `_backlog`），且后续任务在冷却期内不再继续请求 115 接口。
- **修复空结果占用单轮配额**：`run_once()` 仅在 `_process()` 实际返回结果（或抛异常生成失败项）时才累加 `processed` 计数器并在单条处理后写入 `state.json`，跳过仍在静置期或已 `done` 返回 `None` 的文件，避免吃光 `max_files_per_run` 配额或产生无效写盘。
- **修复根目录 CID 失效自愈不彻底**：`_process()` 遇到「云端目录不存在」报错时直接调用 `client.ensure_dir(net_dir)` 并刷新 `_cid_cache`，修复任务根目录文件（`net_dir == base`）走 `_ensure_sub_dir` 仍复用失效 `root_cid` 的问题。
- **补全线程锁覆盖**：为 `_process()` 内对 `record` 字典的所有字段读写、`_clear_stale_missing()`、`_in_incomplete_torrent()`、`tr_state["last_poll"]` 以及 `status_snapshot()` 补齐锁保护；`app/main.py` 的 `/api/status` 与 `/api/tr/test` 统一通过线程安全的快照与 `tr_last_error()` 读取状态。
- **消除 FastAPI 弃用警告**：`app/main.py` 将 `@app.on_event("startup"/"shutdown")` 迁移为标准 `lifespan` 上下文管理器，并把版本号升级至 `1.10`。

#### 115 接口容错（`app/u115.py`）
- **401 / Token 失效自动续期重试**：`access_token(force_refresh=...)` 支持强制刷新；`request()` 遇到 HTTP `401` 或 115 业务错误码 `40140125` / `40140126` 时，自动强制刷新 `access_token` 并重试一次请求，避免 token 提前失效导致任务直接报错。

#### 前端设置页交互修复（`app/templates/index.html`）
- **修复增删任务/路径映射丢失未保存编辑**：新增 `syncTasksFromDom()` 与 `syncMapsFromDom()`，在点击「添加任务/添加路径映射」或「删除」前先将页面输入框的当前值同步回内存数组，避免重绘清空刚刚填写但尚未保存的内容；同步修正测试连接/测试企微保存后的本地基准更新。

#### 测试与文档（`tests/test_app.py`、`README.md`）
- 新增 5 组单元测试覆盖 401/业务码自动刷新重试、空任务跳过与风控不打穿、空结果不占配额、根目录 CID 自愈以及状态快照一致性。
- 在 `README.md` 新增「架构与开发指南（面向维护者 / AI 接手）」与详尽版本历史。

### v1.9
- **修复 P0 启动阻断错误**：修复 v1.8 在 `app/notify.py`（`request_cms`、`flush_pending`、`_gate_load`）、`app/u115.py`（`real_upload`）与 `app/worker.py`（`run_once`）中遗留的语法/缩进错误。
- **修复 OSS 回调误判与连接泄漏（`app/oss.py`、`app/u115.py`）**：OSS 返回 HTTP `203`（115 回调失败返回 XML）时不再兜底返回 `{"state": True}`，防止误判上传成功并删除本地源文件；`upload_part` 增加最多 2 次退避重试；通过上下文管理器自动关闭 `OssMultipart.session`。
- **补全风控异常透传与目录缓存自愈（`app/worker.py`、`app/u115.py`）**：修复 `_ensure_sub_dir`、`find_file`、`_process`、`/open/upload/resume` 捕获 `U115Error`/`Exception` 时误吞子类 `U115RiskError` 的问题；`self._cid_cache` 增加 10 分钟 TTL；`rapid_upload` 二次认证后同步刷新 `code` 字段；`_refresh` 严格校验返回包含 `access_token`；新增只读 `resolve_dir()` 供 `/api/115/dirs` 浏览，不再在浏览目录时误创建空文件夹。
- **修复高并发写盘与状态一致性（`app/worker.py`、`app/auth.py`、`app/config.py`、`app/logger.py`）**：修复 `_flush_torrent_removals` 在无到期种子时每 2 秒触发 `_persist()` 写盘的问题；`_mark_tr_file_done` 改为 `pop` `_tr_file_hash` 防止重复计数；`_backlog` 改为按文件分别保留来源 `source`；远端同名文件匹配要求 `fs` 非空且大小一致；`watchfiles` 监听尊重 `recursive` 开关且按最长 `watch_dir` 前缀归属任务；`Auth` 加锁并按记录的 `iterations` 校验；`115_token.json` 写入尝试设 `0o600`；日志尾部读取改用流式 `deque`。
- **修复通知边界问题（`app/notify.py`）**：企业微信改为按 UTF-8 字节截断（`<= 2000` 字节）避免中文消息超 2048 字节被拒；`_wecom_fetch_token` 加锁并在失败时透出 `errcode`/`errmsg`；`send_wecom` 遇 `40014`/`42001` 自动清缓存重取 token 重试一次并校验数字 `AgentId`；`trigger_cms` 校验非 `0`/`200` 的 `code`；修复冷却为 0 出错退避 60 秒时 `wait_sec` 显示为 0 的问题。
- **修复前端安全与深色模式缺陷（`app/templates/index.html`、`app/templates/login.html`）**：修复 `fmtList` / `loadDir` 拼接 `innerHTML` 未转义 XSS、`esc()` 补全 `>` 和 `'`；修复二维码弹窗关闭后 `clearInterval` 误用及长轮询返回继续调度的问题；补齐 `retry`/`backlog` 来源中文标签与状态错误自动清除；修复登录页深色模式下输入框 `background:#fff` 导致白底白字的问题。
- **建立构建与测试门禁（`tests/test_app.py`、`Dockerfile`、`.github/workflows/docker.yml`）**：新增单元测试集与编译检查，`test` 通过后才构建多架构 Docker 镜像。

### v1.8
- 修复 `real_upload` 捕获 `U115Error` 时误吞子类 `U115RiskError`、以及二次认证请求未隔离风控异常的问题
- 修复 `real_upload` 回调参数为字典时序列化异常、以及 token 刷新合并可能丢失 `refresh_token` 的问题
- 修复扫描进行中并发触发的文件事件或下载完成任务被静默丢弃、以及主动停止时重复入队已处理文件的问题
- 修复续跑队列未刷新批次间隔时间戳、以及每日定时扫描/拦截重试在忙碌或风控冷却期提前写入时间戳导致跳过的问题
- 修复 Transmission 种子完成进度统计口径偏差、以及经由重试/续跑/已存在状态完成的文件未计入整种子移除进度的问题
- 修复 `files_view` 与 `_maybe_retry_held` 遍历文件记录字典未加锁的并发安全问题
- 修复 CMS 通知冷却为 0 时失败高频重试、以及修改企业微信 `secret` 后仍命中旧 token 缓存的问题
- 兼容 115 接口返回 `fc` 字段为整数或字符串的目录/文件判定

### v1.7
- 修复手动运行 `/api/run` 时 `force` 与 `skip_stable` 语义反转的问题
- 修复 `/api/status` 中待移除种子的最近倒计时排序错误（按真实到期时间而非名称字典序）
- 修复 `/api/password` 在传入空 `confirm_password` 时绕过两次密码一致校验的问题
- 修复登录失败节流字典无过期清理及未加锁的问题
- 修复多线程并发读写任务队列、事件队列与状态字典时的线程安全问题（含 `requests.Session` 线程隔离）
- 修复风控冷却期间非事件来源任务（TR / 续跑 / 重试）入队丢失原来源及 `_risk_logged` 未重置的问题
- 修复 `_list_candidates` 排序时遇到文件消失未捕获 `OSError`、同名文件未校验大小、以及 0 字节文件进度除零异常
- 修复 115 接口将所有 HTTP 4xx 误判为风控冷却的问题（现仅针对 405 / 429 及明确风控业务码触发冷却）

### v1.1 ~ v1.6 里程碑摘要
- **v1.6**：全量扫描跳过已传完文件（不再消耗老文件配额），超出每轮上限的文件进续跑队列当天消化完成。
- **v1.5**：区分「种子内容已不存在」与「路径映射错误」，新增秒传重试间隔（默认 120 分钟），重试失败不刷屏通知。
- **v1.4**：整种子秒传完成并删除本地文件后，延迟从 Transmission 移除种子（`delete-local-data=false`）。
- **v1.3 / v1.3.1**：新增上传节奏限制（每轮上限 / 文件间隔 / 405-429 风控冷却）及关闭下载器/改映射后清理陈旧未匹配警告。
- **v1.2**：增加目录 CID 缓存失效自愈及 CMS 5 分钟通知防抖合并节流落盘。
- **v1.1**：移除 Muvyo 功能，页面顶部新增版本显示标签。

## 免责声明

只调用 115 官方开放接口，不涉及破解或绕过会员限制。请遵守 115 服务条款，仅用于备份自己已有的文件。
