# XEmbodied 本地联调手册

## 1. 适用场景

这份手册用于本机验证开放平台接口是否可用，重点验证：

- 服务是否成功监听 `7000` 端口
- Swagger 文档页是否可访问
- 管理员是否能创建调用方和 `API Key`
- 第三方是否能通过 `API Key` 调通 `chat` 接口

本文默认你的服务运行在本机：

```text
http://127.0.0.1:7000
```

## 2. 启动服务

### 2.1 命令行启动

在项目根目录执行：

```bash
uvicorn serve0818:app --host 0.0.0.0 --port 7000 --reload
```

如果你使用项目内置脚本，也可以直接运行：

```bat
run_local.bat
```

### 2.2 启动成功的判断标准

出现类似日志即可认为服务已启动：

```text
Uvicorn running on http://0.0.0.0:7000
```

## 3. 检查端口是否监听

### 3.1 Windows PowerShell

```powershell
Test-NetConnection 127.0.0.1 -Port 7000
```

如果返回：

```text
TcpTestSucceeded : True
```

说明端口监听正常。

### 3.2 Windows 命令行

```cmd
netstat -ano | findstr 7000
```

如果看到 `LISTENING`，说明端口已打开。

## 4. 先访问这几个地址

服务启动后，按顺序访问下面几个地址：

### 4.1 首页

```text
http://127.0.0.1:7000/
```

用于确认前端页面是否正常加载。

### 4.2 健康检查

```text
http://127.0.0.1:7000/health
```

正常情况下会返回一段 JSON，例如：

```json
{
  "ok": true
}
```

### 4.3 Swagger 调试页

```text
http://127.0.0.1:7000/docs
```

这是最接近 Java Swagger 的本地接口调试页面，适合直接点开接口、填参数、发请求。

### 4.4 ReDoc 文档页

```text
http://127.0.0.1:7000/redoc
```

适合查文档，不适合频繁调试。

### 4.5 OpenAPI JSON

```text
http://127.0.0.1:7000/openapi.json
```

这个地址可以导入到 `Apifox`、`Postman`、`Insomnia` 中生成调试集合。

## 5. 管理员登录

### 5.1 页面登录

先访问首页：

```text
http://127.0.0.1:7000/
```

使用管理员账号登录后台。

如果你没有另外配置管理员环境变量，代码默认会初始化一个本地管理员：

- 用户名：`admin`
- 密码：`123456`

仅建议在本地测试环境使用这组默认账号。

### 5.2 接口登录

如果页面暂时不可用，也可以直接调用登录接口：

`POST /login`

请求示例：

```bash
curl -X POST "http://127.0.0.1:7000/login" \
  -H "Content-Type: application/json" \
  -d '{
    "username": "admin",
    "password": "123456"
  }'
```

成功后会返回：

```json
{
  "code": 200,
  "token": "xxxxx",
  "user": {
    "username": "admin",
    "role": "admin"
  }
}
```

后续调用后台管理接口时，需要带上：

```http
Authorization: Bearer 后台登录返回的 token
```

## 6. 创建调用方和 API Key

开放平台的对外接口不使用后台登录 `token`，而是使用单独签发的 `API Key`。

### 6.1 页面创建

登录后台后，进入：

```text
平台设置 & API -> API 授权
```

按这个顺序操作：

1. 新建一个调用方
2. 填写调用方名称
3. 为该调用方创建一把 `API Key`
4. 勾选该 `API Key` 可访问的模块

最小可测权限建议先勾：

- `chat`

如果还要测语音和异步任务，再额外勾：

- `tts`
- `song_jobs`
- `jobs_read`

创建成功后，复制完整明文密钥。

注意：

- 列表页通常只显示脱敏后的预览值
- 完整密钥一般只在创建成功当下返回一次
- 如果当时没保存，需要重新生成或新增一把

### 6.2 接口创建

如果你要直接走接口，也可以先创建调用方，再创建 `API Key`。

#### 第一步：创建调用方

`POST /admin/openapi/clients`

```bash
curl -X POST "http://127.0.0.1:7000/admin/openapi/clients" \
  -H "Authorization: Bearer 后台登录token" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "local-test-client",
    "remark": "本地联调",
    "status": "active"
  }'
```

记下返回里的 `item.id`，作为 `client_id`。

#### 第二步：创建 API Key

`POST /admin/openapi/keys`

```bash
curl -X POST "http://127.0.0.1:7000/admin/openapi/keys" \
  -H "Authorization: Bearer 后台登录token" \
  -H "Content-Type: application/json" \
  -d '{
    "client_id": 1,
    "name": "local-chat-key",
    "allowed_modules": ["chat"],
    "status": "active"
  }'
```

成功后返回里会带完整明文密钥。你后续调用开放平台接口时，使用这把密钥即可。

## 7. 用 Swagger 页面调试开放平台接口

### 7.1 打开文档页

浏览器访问：

```text
http://127.0.0.1:7000/docs
```

### 7.2 找到要测试的接口

先测试最简单的：

`POST /xembodied/v1/chat`

### 7.3 填写请求头

开放平台接口支持两种方式传密钥，二选一即可：

```http
Authorization: Bearer emb_live_xxxxxxxxx
```

或：

```http
X-API-Key: emb_live_xxxxxxxxx
```

### 7.4 填写请求体

```json
{
  "message": "你好，请做一个自我介绍",
  "system_prompt": "你是一名数字展厅讲解员",
  "user_id": "local-debug-user-001"
}
```

### 7.5 判断是否调通

如果成功，通常会返回：

```json
{
  "ok": true,
  "module": "chat",
  "answer": "......",
  "conversation_id": "......"
}
```

这表示：

- 服务可访问
- `API Key` 生效
- `chat` 模块权限正确
- 下游对话服务可用

## 8. 用 curl 调试开放平台接口

### 8.1 Chat

```bash
curl -X POST "http://127.0.0.1:7000/xembodied/v1/chat" \
  -H "Authorization: Bearer emb_live_your_key" \
  -H "Content-Type: application/json" \
  -d '{
    "message": "你好，请做一个自我介绍",
    "system_prompt": "你是一名数字展厅讲解员",
    "user_id": "local-debug-user-001"
  }'
```

### 8.2 TTS

```bash
curl -X POST "http://127.0.0.1:7000/xembodied/v1/tts" \
  -H "Authorization: Bearer emb_live_your_key" \
  -H "Content-Type: application/json" \
  -d '{
    "spk_id": "speaker_demo",
    "text": "欢迎使用 XEmbodied 开放平台"
  }'
```

### 8.3 Song Job

```bash
curl -X POST "http://127.0.0.1:7000/xembodied/v1/song/jobs" \
  -H "Authorization: Bearer emb_live_your_key" \
  -H "Content-Type: application/json" \
  -d '{
    "tags": "pop, upbeat, female vocal",
    "lyrics": "hello world\nthis is my song",
    "song_name": "demo_song",
    "duration_seconds": 120
  }'
```

## 9. 用 Apifox 或 Postman 调试

如果你希望像 Java 项目那样长期维护接口调试集合，推荐使用 `Apifox` 或 `Postman`。

### 9.1 导入方式

推荐导入：

```text
http://127.0.0.1:7000/openapi.json
```

### 9.2 建议配置一个本地环境

- `BASE_URL = http://127.0.0.1:7000`
- `API_KEY = emb_live_xxxxxxxxx`

### 9.3 建议统一加请求头

```http
Authorization: Bearer {{API_KEY}}
Content-Type: application/json
```

### 9.4 第一条建议先测的接口

```text
POST {{BASE_URL}}/xembodied/v1/chat
```

原因：

- 参数最少
- 返回最快
- 不依赖音频文件下载
- 更容易判断鉴权和下游链路是否打通

## 10. 推荐的本地联调顺序

建议你严格按下面顺序验证，不要一上来就测最复杂的异步任务：

1. `http://127.0.0.1:7000/health` 返回 `ok: true`
2. `http://127.0.0.1:7000/docs` 能打开
3. 后台管理员能登录
4. 成功创建调用方
5. 成功创建 `API Key`
6. 先调通 `POST /xembodied/v1/chat`
7. 再调 `POST /xembodied/v1/tts`
8. 最后调 `POST /xembodied/v1/song/jobs`

这样排错成本最低。

## 11. 常见问题排查

### 11.1 `127.0.0.1:7000` 打不开

优先检查：

- `uvicorn` 是否真的启动
- 端口 `7000` 是否被别的进程占用
- 本机防火墙是否拦截

### 11.2 `/docs` 打不开

先确认：

- 服务是否启动成功
- 控制台是否有启动异常
- `http://127.0.0.1:7000/openapi.json` 是否能打开

### 11.3 返回 `401`

通常表示：

- 没带 `API Key`
- `Authorization` 头格式不对
- 密钥填成了脱敏预览值，不是完整明文

正确格式：

```http
Authorization: Bearer emb_live_xxxxxxxxx
```

### 11.4 返回 `403`

通常表示：

- `API Key` 已禁用
- `API Key` 已过期
- 没有当前模块权限

例如调用 `chat` 时，必须给该 key 勾选 `chat` 模块。

### 11.5 返回 `502`

通常不是开放平台网关本身的问题，而是下游服务异常，例如：

- 对话服务不可用
- TTS 服务不可用
- 歌曲生成工作流异常

这时应该先看服务端控制台日志。

### 11.6 `song/jobs` 能创建但一直不完成

优先检查：

- 下游歌曲生成服务是否在线
- 轮询接口是否使用了同一把 `API Key`
- 是否已经给 `jobs_read` 模块权限

## 12. 本地联调的最低成功标准

只要你本地完成下面三件事，就可以认为开放平台基础链路是通的：

1. 成功打开 `http://127.0.0.1:7000/docs`
2. 成功创建一把可用的开放平台 `API Key`
3. 成功调用 `POST /xembodied/v1/chat` 并返回 `ok: true`

做到这一步，再继续扩展 `tts` 和异步任务即可。
