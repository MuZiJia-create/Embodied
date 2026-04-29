# XEmbodied Open Platform Guide

## 1. 概述

本平台已提供一套面向第三方的开放接口，统一前缀为：

```text
/xembodied/v1
```

第三方系统不应直接调用控制台内部接口，例如：

- `/proxy/*`
- `/synthesize`
- `/synthesize_stream`
- `/chat/send`

这些接口保留给平台自身前端控制台使用。  
第三方接入时，应使用管理员在后台签发的 `API Key` 调用开放接口。

如果你当前是在本机做联调，建议先阅读：

- [LOCAL_XEMBODIED_TEST_MANUAL.md](LOCAL_XEMBODIED_TEST_MANUAL.md)
- [XEMBODIED_DEBUG_CHECKLIST.md](XEMBODIED_DEBUG_CHECKLIST.md)

## 2. 接入前准备

管理员需要在平台后台完成以下步骤：

1. 进入 `平台设置 & API` -> `API 授权`
2. 新增一个调用方
3. 为该调用方创建一把 `API Key`
4. 为该 `API Key` 勾选可访问模块

当前已开放的模块如下：

- `tts`
- `chat`
- `song_jobs`
- `jobs_read`

说明：

- `tts`：文本转语音
- `chat`：文本问答
- `song_jobs`：提交歌曲生成异步任务
- `jobs_read`：查询异步任务状态与下载结果

## 3. 鉴权方式

所有开放接口都需要携带 `API Key`。

推荐使用：

```http
Authorization: Bearer emb_live_xxxxxxxxx
```

也支持：

```http
X-API-Key: emb_live_xxxxxxxxx
```

### 示例

```bash
curl -X POST "http://127.0.0.1:7000/xembodied/v1/chat" \
  -H "Authorization: Bearer emb_live_your_key" \
  -H "Content-Type: application/json" \
  -d '{"message":"你好"}'
```

## 4. 常见错误码

| 状态码 | 含义 |
|---|---|
| `400` | 请求参数错误 |
| `401` | 缺少 API Key 或 API Key 无效 |
| `403` | API Key 被禁用、已过期，或没有该模块权限 |
| `404` | 资源不存在 |
| `409` | 任务未完成，暂时不能取结果 |
| `500` | 平台内部异常 |
| `502` | 下游模型服务异常 |

## 5. 接口目录

### 5.1 文本转语音

`POST /xembodied/v1/tts`

#### 请求体

```json
{
  "spk_id": "speaker_demo",
  "text": "欢迎使用开放平台接口。"
}
```

#### 返回示例

```json
{
  "ok": true,
  "module": "tts",
  "spk_id": "speaker_demo",
  "sample_rate": 24000,
  "audio_format": "wav",
  "audio_base64": "UklGRiQAAABXQVZF..."
}
```

说明：

- `audio_base64` 为完整 WAV 音频内容的 Base64 编码
- 调用方收到后可自行解码保存为 `.wav`

### 5.2 文本问答

`POST /xembodied/v1/chat`

#### 请求体

```json
{
  "message": "请介绍一下你自己",
  "system_prompt": "你是一名数字展厅讲解员",
  "conversation_id": null,
  "user_id": "client-user-001"
}
```

#### 返回示例

```json
{
  "ok": true,
  "module": "chat",
  "answer": "你好，我是一名数字展厅讲解员。",
  "conversation_id": "8d7d4c7a-xxxx",
  "raw": {
    "answer": "你好，我是一名数字展厅讲解员。",
    "conversation_id": "8d7d4c7a-xxxx"
  }
}
```

说明：

- `conversation_id` 可用于多轮对话续接
- `raw` 为底层对话服务的原始返回，便于调试

### 5.3 提交歌曲生成任务

`POST /xembodied/v1/song/jobs`

#### 请求体

```json
{
  "tags": "pop, upbeat, female vocal",
  "lyrics": "hello world\nthis is my song",
  "song_name": "demo_song",
  "duration_seconds": 120,
  "seed": 12345
}
```

#### 返回示例

```json
{
  "job_id": "song:1b2c3d4e5f6a",
  "task_id": "1b2c3d4e5f6a",
  "job_type": "song",
  "status": "queued",
  "progress": 0,
  "message": "queued",
  "created_at": "2026-04-27T10:00:00+0800",
  "updated_at": "2026-04-27T10:00:00+0800",
  "song_name": "demo_song",
  "result": {
    "files": {},
    "poll_url": "/xembodied/v1/jobs/song:1b2c3d4e5f6a",
    "result_url": "/xembodied/v1/jobs/song:1b2c3d4e5f6a/result"
  }
}
```

说明：

- 歌曲生成是异步任务
- 返回 `job_id` 后，应轮询任务状态接口

### 5.4 查询任务状态

`GET /xembodied/v1/jobs/{job_id}`

当前支持：

- `song:{task_id}`

#### 返回示例

```json
{
  "job_id": "song:1b2c3d4e5f6a",
  "task_id": "1b2c3d4e5f6a",
  "job_type": "song",
  "status": "running",
  "progress": 30,
  "message": "running",
  "created_at": "2026-04-27T10:00:00+0800",
  "updated_at": "2026-04-27T10:00:12+0800",
  "song_name": "demo_song",
  "result": {
    "files": {},
    "poll_url": "/xembodied/v1/jobs/song:1b2c3d4e5f6a",
    "result_url": "/xembodied/v1/jobs/song:1b2c3d4e5f6a/result"
  }
}
```

任务状态常见值：

- `queued`
- `running`
- `completed`
- `failed`

### 5.5 获取任务结果

`GET /xembodied/v1/jobs/{job_id}/result`

当任务未完成时，会返回：

- `409`

任务完成后，返回示例：

```json
{
  "job_id": "song:1b2c3d4e5f6a",
  "task_id": "1b2c3d4e5f6a",
  "job_type": "song",
  "status": "completed",
  "progress": 100,
  "message": "song ready",
  "created_at": "2026-04-27T10:00:00+0800",
  "updated_at": "2026-04-27T10:01:10+0800",
  "song_name": "demo_song",
  "result": {
    "files": {
      "song": {
        "filename": "demo_song.flac",
        "download_url": "/xembodied/v1/files/song/1b2c3d4e5f6a/demo_song.flac",
        "media_type": "audio/flac",
        "size": 1234567
      }
    },
    "poll_url": "/xembodied/v1/jobs/song:1b2c3d4e5f6a",
    "result_url": "/xembodied/v1/jobs/song:1b2c3d4e5f6a/result"
  }
}
```

### 5.6 下载结果文件

`GET /xembodied/v1/files/{task_kind}/{task_id}/{filename}`

当前支持：

- `task_kind = song`

示例：

```text
/xembodied/v1/files/song/1b2c3d4e5f6a/demo_song.flac
```

下载文件时同样需要带 `API Key`。

## 6. curl 调用示例

### 6.1 TTS

```bash
curl -X POST "http://127.0.0.1:7000/xembodied/v1/tts" \
  -H "Authorization: Bearer emb_live_your_key" \
  -H "Content-Type: application/json" \
  -d '{
    "spk_id": "speaker_demo",
    "text": "欢迎使用开放平台接口"
  }'
```

### 6.2 Chat

```bash
curl -X POST "http://127.0.0.1:7000/xembodied/v1/chat" \
  -H "Authorization: Bearer emb_live_your_key" \
  -H "Content-Type: application/json" \
  -d '{
    "message": "请介绍一下你自己",
    "system_prompt": "你是一名数字讲解员"
  }'
```

### 6.3 Song Job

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

### 6.4 Poll Job

```bash
curl -X GET "http://127.0.0.1:7000/xembodied/v1/jobs/song:1b2c3d4e5f6a" \
  -H "Authorization: Bearer emb_live_your_key"
```

## 7. Python 调用示例

### 7.1 Chat

```python
import requests

BASE_URL = "http://127.0.0.1:7000"
API_KEY = "emb_live_your_key"

resp = requests.post(
    f"{BASE_URL}/xembodied/v1/chat",
    headers={
        "Authorization": f"Bearer {API_KEY}",
        "Content-Type": "application/json",
    },
    json={
        "message": "请介绍一下你自己",
        "system_prompt": "你是一名数字讲解员",
    },
    timeout=60,
)

resp.raise_for_status()
data = resp.json()
print(data["answer"])
```

### 7.2 TTS 并保存音频

```python
import base64
import requests

BASE_URL = "http://127.0.0.1:7000"
API_KEY = "emb_live_your_key"

resp = requests.post(
    f"{BASE_URL}/xembodied/v1/tts",
    headers={
        "Authorization": f"Bearer {API_KEY}",
        "Content-Type": "application/json",
    },
    json={
        "spk_id": "speaker_demo",
        "text": "欢迎使用开放平台接口",
    },
    timeout=120,
)

resp.raise_for_status()
data = resp.json()

audio_bytes = base64.b64decode(data["audio_base64"])
with open("tts_output.wav", "wb") as f:
    f.write(audio_bytes)
```

### 7.3 歌曲任务提交与轮询

```python
import time
import requests

BASE_URL = "http://127.0.0.1:7000"
API_KEY = "emb_live_your_key"
HEADERS = {"Authorization": f"Bearer {API_KEY}"}

create_resp = requests.post(
    f"{BASE_URL}/xembodied/v1/song/jobs",
    headers={**HEADERS, "Content-Type": "application/json"},
    json={
        "tags": "pop, upbeat, female vocal",
        "lyrics": "hello world\nthis is my song",
        "song_name": "demo_song",
        "duration_seconds": 120,
    },
    timeout=60,
)
create_resp.raise_for_status()
job = create_resp.json()
job_id = job["job_id"]

while True:
    poll_resp = requests.get(f"{BASE_URL}/xembodied/v1/jobs/{job_id}", headers=HEADERS, timeout=60)
    poll_resp.raise_for_status()
    status_data = poll_resp.json()
    status = status_data["status"]
    print("status =", status, "progress =", status_data.get("progress"))

    if status == "completed":
        result = requests.get(f"{BASE_URL}/xembodied/v1/jobs/{job_id}/result", headers=HEADERS, timeout=60).json()
        song_info = result["result"]["files"]["song"]
        download_url = song_info["download_url"]

        file_resp = requests.get(f"{BASE_URL}{download_url}", headers=HEADERS, timeout=300)
        file_resp.raise_for_status()
        with open(song_info["filename"], "wb") as f:
            f.write(file_resp.content)
        break

    if status == "failed":
        raise RuntimeError(status_data.get("message") or "song job failed")

    time.sleep(5)
```

## 8. JavaScript fetch 示例

```javascript
const API_KEY = "emb_live_your_key";
const BASE_URL = "http://127.0.0.1:7000";

async function callChat() {
  const resp = await fetch(`${BASE_URL}/xembodied/v1/chat`, {
    method: "POST",
    headers: {
      "Authorization": `Bearer ${API_KEY}`,
      "Content-Type": "application/json"
    },
    body: JSON.stringify({
      message: "你好",
      system_prompt: "你是一名数字讲解员"
    })
  });

  if (!resp.ok) {
    throw new Error(await resp.text());
  }

  const data = await resp.json();
  console.log(data.answer);
}
```

## 9. 最佳实践

### 9.1 API Key 安全

- 不要把 `API Key` 写死在前端页面
- 不要把 `API Key` 暴露给浏览器端用户
- 推荐只在服务端保存和调用

### 9.2 异步任务轮询

- 推荐轮询间隔 `3~10 秒`
- 不建议每秒轮询
- 建议设置最大超时时间

### 9.3 错误处理

- `401`：检查 `API Key` 是否正确
- `403`：检查模块权限、启停状态、过期时间
- `409`：继续轮询，不要直接判定失败
- `502`：通常是模型服务或下游服务暂时不可用

### 9.4 返回路径处理

文档里的 `download_url` 可能是相对路径，例如：

```text
/xembodied/v1/files/song/xxx/demo.flac
```

调用方应自行拼接完整地址，例如：

```text
http://127.0.0.1:7000/xembodied/v1/files/song/xxx/demo.flac
```

## 10. 当前版本说明

当前开放平台为第一版 MVP，已开放：

- 文本转语音
- 文本问答
- 歌曲生成任务
- 任务状态查询
- 结果文件下载

后续可继续扩展：

- 空间生成
- 音频生成
- 3D 模型生成
- 更完整的限流、配额、套餐与 SDK
