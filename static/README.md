# 运行环境说明

本目录用于 FastAPI 静态资源挂载。

- 若存在 `static/index.html`，根路由 `/` 会优先返回这里的首页。
- 若不存在，会继续尝试返回 `static/web.html`。
- 若仍不存在，系统最后才兼容回退到仓库根目录下的 `web.html`。

## 当前页面状态

- `static/web.html`：当前主页面，后续前端修改默认以此文件为准。
- `static/dreamLight.html`：语音交互参考页，核心语音能力已经合并到 `web.html` 的“语音处理引擎”模块。

## 语音模块说明

当前 `web.html` 内已集成：

- 普通 TTS
- 帧化流式 TTS
- 流式打断
- 流式音频下载
- 声纹注册
- 声纹矩阵库
- 语音对话面板
- 麦克风实时识别

如果后续继续改语音模块，优先同时检查：

- `static/web.html`
- `embodied_app/route_groups/voice_chat.py`
- `serve0818.py`
