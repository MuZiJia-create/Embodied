# Embodied

本地部署版说明。

## 结构

- `serve0818.py`：FastAPI 启动入口与核心业务聚合文件
- `embodied_app/route_groups/`：拆分后的后端路由组
  - `admin_api.py`：用户管理、后台 API 管理、开放平台后台管理
  - `proxy_openapi.py`：代理任务接口、开放平台对外接口
  - `voice_chat.py`：语音能力、说话人管理、聊天流与 WebSocket 接口
- `static/`：静态资源目录
  - `index.html`：如存在则作为默认首页
  - `web.html`：当前默认前端单页，根路由会优先回退到这里
- `data/speakers/`：说话人数据目录
- `DEPLOYMENT_LOG.md`：部署日志
- `requirements.txt`：基于当前本地环境整理出的依赖清单

## 本地运行

### 1. 激活环境

```powershell
conda activate embodied
```

### 2. 启动服务

```powershell
uvicorn serve0818:app --host 0.0.0.0 --port 7000 --reload
```

### 3. 访问页面

默认访问：

- <http://127.0.0.1:7000/>

## 说明

这个项目不是标准的前后端分离工程，更像是：

- 一个 `FastAPI` 后端
- 一个放在 `static/` 目录下的前端页面
- 通过环境变量连接外部的 FunASR / CosyVoice / Dify 服务

## 关键环境变量

- `FUNASR_WS_URL`
- `COSYVOICE_URL`
- `COSYVOICE_OUT_SR`
- `DIFY_BASE`
- `DIFY_API_BASE`
- `DIFY_API_KEY`
- `DIFY_USER_ID`
- `ADMIN_USER`
- `ADMIN_PWD`
- `SPEAKER_DIR`

如果这些外部服务不可用，服务可能可以启动，但语音或对话功能不一定完整可用。
