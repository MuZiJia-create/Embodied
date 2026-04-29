# XEmbodied 开放平台调试清单

## 1. 调试目标

本清单用于验证 XEmbodied 开放平台是否具备对外可交付能力。

当前对外地址前缀为：

```text
/xembodied/v1
```

当前已开放模块：

- `tts`
- `chat`
- `song_jobs`
- `jobs_read`

## 2. 前置准备

在开始联调前，确认以下项目已经完成：

1. 平台服务已启动
2. 管理员可以登录后台
3. 已创建至少一个调用方
4. 已创建至少一把 API Key
5. 已为该 API Key 勾选正确模块权限
6. 外部依赖服务可用

涉及的外部依赖通常包括：

- CosyVoice
- Dify
- ComfyUI

## 3. 基础访问检查

### 3.1 服务可访问

检查主页：

```text
http://127.0.0.1:7000/
```

预期：

- 页面能打开
- 后台可正常登录

### 3.2 后台开放平台页面可访问

进入：

- `平台设置 & API`
- `API 授权`

预期：

- 能看到调用方、API Key、开放接口目录、调用日志

## 4. 鉴权检查

### 4.1 缺少 API Key

请求：

```bash
curl -X POST "http://127.0.0.1:7000/xembodied/v1/chat" \
  -H "Content-Type: application/json" \
  -d '{"message":"hello"}'
```

预期：

- 返回 `401`

### 4.2 错误 API Key

请求：

```bash
curl -X POST "http://127.0.0.1:7000/xembodied/v1/chat" \
  -H "Authorization: Bearer emb_live_invalid_key" \
  -H "Content-Type: application/json" \
  -d '{"message":"hello"}'
```

预期：

- 返回 `401`

### 4.3 无权限模块

操作：

1. 创建一把只勾选 `tts` 的 API Key
2. 用这把 Key 去请求 `chat`

预期：

- 返回 `403`

### 4.4 禁用 Key

操作：

1. 后台将 API Key 状态改成禁用
2. 再次调用任意开放接口

预期：

- 返回 `403`

### 4.5 过期 Key

操作：

1. 设置一个已过期时间戳
2. 再次调用任意开放接口

预期：

- 返回 `403`

## 5. Chat 接口调试

接口：

```text
POST /xembodied/v1/chat
```

### 5.1 最小请求

```bash
curl -X POST "http://127.0.0.1:7000/xembodied/v1/chat" \
  -H "Authorization: Bearer emb_live_your_key" \
  -H "Content-Type: application/json" \
  -d '{"message":"你好"}'
```

预期：

- 返回 `200`
- 返回体里有 `answer`
- `module = "chat"`

### 5.2 带 system_prompt

请求体：

```json
{
  "message": "介绍一下你自己",
  "system_prompt": "你是一名数字讲解员"
}
```

预期：

- 返回结果明显受 `system_prompt` 影响

### 5.3 多轮对话

操作：

1. 第一次调用获取 `conversation_id`
2. 第二次调用带上该 `conversation_id`

预期：

- 能连续对话
- 上下文能延续

## 6. TTS 接口调试

接口：

```text
POST /xembodied/v1/tts
```

### 6.1 正常请求

```bash
curl -X POST "http://127.0.0.1:7000/xembodied/v1/tts" \
  -H "Authorization: Bearer emb_live_your_key" \
  -H "Content-Type: application/json" \
  -d '{
    "spk_id": "speaker_demo",
    "text": "欢迎使用 XEmbodied 开放平台"
  }'
```

预期：

- 返回 `200`
- 有 `audio_base64`
- 有 `sample_rate`
- `audio_format = "wav"`

### 6.2 无效 spk_id

请求体：

```json
{
  "spk_id": "not_exists",
  "text": "test"
}
```

预期：

- 返回 `404` 或明确错误信息

### 6.3 音频解码验证

操作：

1. 将 `audio_base64` 解码为本地 `.wav`
2. 播放该文件

预期：

- 文件能正常播放
- 音频内容与文本一致

## 7. 歌曲任务调试

接口：

- `POST /xembodied/v1/song/jobs`
- `GET /xembodied/v1/jobs/{job_id}`
- `GET /xembodied/v1/jobs/{job_id}/result`

### 7.1 提交任务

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

预期：

- 返回 `job_id`
- `status = queued` 或 `running`

### 7.2 轮询任务

```bash
curl -X GET "http://127.0.0.1:7000/xembodied/v1/jobs/song:task_id_here" \
  -H "Authorization: Bearer emb_live_your_key"
```

预期：

- 状态在以下值之间变化：
  - `queued`
  - `running`
  - `completed`
  - `failed`

### 7.3 未完成时获取结果

```bash
curl -X GET "http://127.0.0.1:7000/xembodied/v1/jobs/song:task_id_here/result" \
  -H "Authorization: Bearer emb_live_your_key"
```

预期：

- 返回 `409`

### 7.4 完成后获取结果

预期：

- 返回文件列表
- 至少包含 `song`
- 有 `download_url`

### 7.5 下载文件

操作：

1. 使用结果里的 `download_url`
2. 继续带 `Authorization: Bearer ...`

预期：

- 能下载到音频文件
- 下载后的文件可正常播放

## 8. 调用日志检查

后台位置：

- `平台设置 & API`
- `API 授权`
- `调用日志`

### 8.1 成功请求日志

预期：

- 有调用方名称
- 有 Key 脱敏预览
- 有模块名
- 有路径
- 有状态码
- 有耗时
- 有 IP

### 8.2 错误请求日志

操作：

1. 用错误 Key 调用
2. 用无权限 Key 调用
3. 提交错误参数

预期：

- 日志能记录失败请求
- 能看到对应状态码和错误原因

## 9. 回归检查

在开放平台联调通过后，再检查以下功能是否仍可用：

1. 用户管理
2. 调用方管理
3. API Key 管理
4. 控制台内部 TTS
5. 控制台内部 Chat
6. 控制台内部歌曲生成历史

预期：

- 开放平台改造不影响原控制台流程

## 10. 验收标准

满足以下条件，才可认为开放平台具备交付条件：

1. 正确 Key + 正确模块权限可以成功调用
2. 错误 Key / 无权限 / 过期 / 禁用都能正确拒绝
3. `chat`、`tts` 同步接口可用
4. `song jobs` 异步流程可跑通
5. 结果文件可正常下载
6. 调用日志可记录成功和失败请求
7. 文档示例可以按原样跑通

## 11. 当前风险提示

如果以下依赖不可用，开放平台接口可能会失败：

- Dify 不可用：`chat` 失败
- CosyVoice 不可用：`tts` 失败
- ComfyUI 不可用：`song jobs` 失败

因此验收时应区分：

- 平台鉴权/路由问题
- 下游模型服务问题

建议在联调记录中单独标注失败原因，避免误判。
