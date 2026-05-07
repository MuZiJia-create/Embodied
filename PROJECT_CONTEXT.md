# Project Context

本文件用于后续新对话快速接手当前项目状态。

## 当前入口

- 后端启动入口：`serve0818.py`
- 当前主前端页面：`static/web.html`
- 根路由优先级：
  1. `static/index.html`
  2. `static/web.html`
  3. 仓库根目录旧版 `web.html`（兼容回退）

## 当前前后端结构

- `serve0818.py`
  - 仍是 FastAPI 主入口
  - 已逐步把能力拆到 `embodied_app/route_groups/`
- `embodied_app/route_groups/admin_api.py`
  - 用户管理
  - 开放平台后台管理
- `embodied_app/route_groups/proxy_openapi.py`
  - 开放平台代理接口
- `embodied_app/route_groups/voice_chat.py`
  - 语音合成
  - 说话人管理
  - 语音聊天
  - WebSocket 识别与字幕推送

## 前端语音模块现状

- `static/web.html` 是当前真实使用页面。
- `static/dreamLight.html` 现在主要作为参考页面，不是主入口。
- 已把 `dreamLight` 的核心语音体验集成进 `web.html` 的“语音处理引擎”模块。

### 已集成内容

- 普通 TTS 合成
- 帧化流式 TTS 合成
- 流式打断
- 流式音频下载
- 声纹注册
- 声纹矩阵库查看/编辑/删除
- 语音对话面板
- 麦克风实时 ASR
- `/chat/ws` 与 `/talk/ws` 联动的流式对话显示

### 当前前端关键点

- `tts / clone / asr` 三个子 tab 已共用同一套声纹数据刷新逻辑。
- 语音相关请求默认走鉴权头 `getAuthHeaders()`。
- `dreamLight.html` 之前访问不到声纹库的根因是未带鉴权；主页面 `web.html` 已修复为带鉴权请求。

## 语音相关关键接口

- `POST /synthesize`
  - 非流式 TTS
- `POST /synthesize_stream?framed=1`
  - 帧化流式 TTS，推荐模式
- `POST /synthesize_stream?framed=0`
  - 连续 PCM 兼容模式
- `POST /speakers/register`
  - 声纹注册
- `GET /speakers`
  - 声纹列表
- `PUT /speakers/{spk_id}`
  - 更新提示词
- `PUT /speakers/{spk_id}/rename`
  - 重命名声纹
- `DELETE /speakers/{spk_id}`
  - 删除声纹
- `POST /chat/start`
  - 初始化对话上下文
- `POST /chat/ask_tts_stream`
  - 问答并返回流式语音
- `WS /talk/ws`
  - 麦克风上行 PCM，返回 ASR partial/final 和部分字幕事件
- `WS /chat/ws`
  - 文本模式下的字幕推送通道

## 数据目录

- 说话人/音色数据当前仍按 `SPEAKER_DIR` 指向的目录读取。
- 默认可重点检查：
  - `data/speakers/`
- 如果从旧目录迁移数据，优先确认：
  - 参考音频
  - 声纹缓存文件
  - 元数据命名是否与当前 `spk_id` 一致

## 最近已完成的业务改动

- 用户管理增加删除能力
- API Key 创建后弹出密钥复制弹窗
- 普通用户 API 模块仅展示自己创建的数据
- 切换账号时清理前一用户的页面过程态
- 账号支持有效期 `account_expires_at`
- 开放平台文档、接入文档、调试清单已补充
- `web.html` 语音处理模块已按 `dreamLight` 思路重构

## 启动与联调

常用启动命令：

```bash
uvicorn serve0818:app --host 0.0.0.0 --port 7000 --reload
```

如果你本地或服务器使用的是其他端口，前端默认跟随当前页面 `location.host` 调接口。

## 新对话建议先读

1. `README.md`
2. `PROJECT_CONTEXT.md`
3. `static/README.md`

如果任务集中在开放平台，再读：

- `OPENAPI_GUIDE.md`
- `XEMBODIED_DEBUG_CHECKLIST.md`
