# Dify + Funasr + TTS
# -*- coding: utf-8 -*-
"""
FastAPI 服务：FunASR + CosyVoice

主要特性与修复：
- 复用 HTTP keep-alive 持久连接（CosyVoice 端）
- 参考音频内存缓存 + 启动预加载（避免反复磁盘读）
- 按常用标点切句（不再截断首句）
- 新增“按句帧化流”（默认 /synthesize_stream?framed=1）：逐句合成、淡入淡出、逐句推送，前端顺序播放
- 保留原始连续 PCM 流兼容（/synthesize_stream?framed=0）
- /clone_stream 作为兼容端点保留，并支持 framed=1/0
- 句边界淡入淡出，避免“滋滋/电流声”
- 首句预检不提前关闭，避免“首句被吞”
- FunASR 识别（可选，未配置时跳过）
- 说话人管理接口 /speakers（列表/读写/注册/删除）
- 静态资源 /static 与 /health 健康检查

运行：
  uvicorn serve03:app --host 0.0.0.0 --port 7000 --reload
"""

import os
import copy
import io
import re
import ssl
import json
import uuid
import time
import shutil
import base64
import asyncio
import tempfile
import logging
import subprocess
import struct
import mimetypes
import hmac
import hashlib
import sqlite3
from urllib.parse import urlparse, unquote
from typing import Optional, Dict, Any, Iterator, Tuple, List
from fastapi import WebSocket, WebSocketDisconnect
import threading
import numpy as np
import soundfile as sf
import websockets
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

import secrets
from fastapi.security import OAuth2PasswordBearer
from pydantic import BaseModel
from fastapi import FastAPI, UploadFile, File, Form, HTTPException, Body, Request, Query, Depends, BackgroundTasks, Header

try:
    import torchaudio

    _HAS_TORCHAUDIO = True
except Exception:
    _HAS_TORCHAUDIO = False

from fastapi import FastAPI, UploadFile, File, Form, HTTPException, Body, Request, Query
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles

# ================== 配置（可用环境变量覆盖） ==================
# FUNASR_WS_URL = os.getenv("FUNASR_WS_URL", "wss://dfd6fe288f82.ngrok-free.app")  # 例如 wss://xxx.ngrok-free.app
FUNASR_WS_URL = os.getenv("FUNASR_WS_URL", "wss://47.99.87.94:10095/")  # 例如 wss://xxx.ngrok-free.app
#COSYVOICE_URL = os.getenv("COSYVOICE_URL", "http://47.99.87.94:50000/inference_zero_shot")
COSYVOICE_URL = os.getenv("COSYVOICE_URL", "http://127.0.0.1:50000/inference_zero_shot")
# COSYVOICE_URL = os.getenv("COSYVOICE_URL", "https://0e8bcd620a79.ngrok-free.app/inference_zero_shot")
COSYVOICE_OUT_SR = int(os.getenv("COSYVOICE_OUT_SR", "24000"))
PRINT_DEBUG = os.getenv("PRINT_DEBUG", "1") == "1"

# 增大流式分片大小以提升 CosyVoice 输出速度。默认 1024 字节较小，
# 可根据网络和端点性能调节。改为 2048 字节可减少 HTTP 迭代次数，加快播放。
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", "2048"))

# 在流式播放完成后仍需延迟一段时间才允许接收下一轮语音输入（秒）。
# FunASR 识别有一定延迟，导致最后一个大模型文本 token 与合成音频播放之间存在
# 1~2 秒的间隙。若立即取消屏蔽可能导致识别结果被当作新的输入。因此，用户可通
# 过环境变量 POST_STREAM_DELAY_S 自定义此缓冲时间（默认为 1.5 秒）。
POST_STREAM_DELAY_S = float(os.getenv("POST_STREAM_DELAY_S", "6.18"))

# 每句淡入淡出（毫秒），平滑边界，去除“电流声”
FADE_MS = int(os.getenv("FADE_MS", "5"))
# 仅在“连续流 legacy 模式”下使用的段间守护静音（毫秒），帧化模式不需要
GUARD_SIL_MS = int(os.getenv("GUARD_SIL_MS", "0"))

# 保活配置（可选）
WARM_KEEPALIVE = os.getenv("WARM_KEEPALIVE", "0") == "1"
KEEPALIVE_SECS = int(os.getenv("KEEPALIVE_SECS", "60"))
WARMUP_TEXT = os.getenv("WARMUP_TEXT", "嗯")
WARMUP_SPK_ID = os.getenv("WARMUP_SPK_ID", "")

# 说话人目录
SPEAKER_DIR = os.getenv("SPEAKER_DIR", os.path.abspath("data/speakers"))
os.makedirs(SPEAKER_DIR, exist_ok=True)

# dify 参数
DIFY_BASE = os.getenv("DIFY_BASE", "http://47.99.87.94:8188").rstrip("/")
# DIFY_KEY = os.getenv("DIFY_KEY", "app-QNreoFnMQd0aUMrydTHZEPeF")
DIFY_KEY = os.getenv("DIFY_KEY", "app-v537vvHuHItffkP5jX61Z8CP")

# ---------------------------------------------------------------------------
# 额外的 Dify 配置（阻塞式聊天接口）
#
# 在最初的 serve05 中只实现了流式 SSE 方式与 TTS 的桥接，本次整合引入
# app_voice_dify 的功能，需要支持阻塞式文本返回的聊天接口以及相关工具函
# 数。下面的配置与 app_voice_dify 保持一致，其中 DIFY_USER_ID 用于
# 区分来自不同浏览器的用户，DIFY_INSECURE 控制是否跳过 https 证书校验。
DIFY_API_BASE = os.getenv("DIFY_API_BASE", DIFY_BASE).rstrip("/")
DIFY_API_KEY = os.getenv("DIFY_API_KEY", DIFY_KEY)
DIFY_USER_ID = os.getenv("DIFY_USER_ID", "web-user-1")
# 在某些测试环境下需要忽略 SSL 校验，可设置为 1
DIFY_INSECURE = os.getenv("DIFY_INSECURE", "0") == "1"

# 鉴权参数
AUTH_DB_PATH = os.getenv("AUTH_DB_PATH", os.path.abspath("data/auth/users.db"))
AUTH_TOKEN_TTL = int(os.getenv("AUTH_TOKEN_TTL", "86400"))
TOKEN_SIGNING_KEY = os.getenv("TOKEN_SIGNING_KEY", "change-me-in-production")
PWD_HASH_ITERATIONS = int(os.getenv("PWD_HASH_ITERATIONS", "200000"))

def _dify_join_url(base: str, *parts: str) -> str:
    """
    拼接 URL，保证只有单个斜杠分隔。
    """
    s = base.rstrip("/")
    for p in parts:
        s += "/" + p.strip("/")
    return s

def _dify_normalize_base(base: str) -> str:
    """
    规整 Dify 根地址，确保以 /v1 结尾。

    - 如果结尾是 /api，则替换为 /v1
    - 如果没有尾巴，则补上 /v1
    """
    base = (base or "").strip().rstrip("/")
    if not base:
        return "http://47.99.87.94:8188/v1"
    if base.endswith("/v1"):
        return base
    if base.endswith("/api"):
        return base[:-4] + "/v1"
    return base + "/v1"

def _dify_headers() -> Dict[str, str]:
    return {
        "Authorization": f"Bearer {DIFY_API_KEY}",
        "Content-Type": "application/json",
    }

def _dify_request_json(method: str, url: str, payload: Optional[dict]) -> Tuple[int, str, Optional[dict]]:
    """
    封装 requests 调用，返回状态码、文本以及解析后的 json。出现异常时抛 HTTPException。
    """
    t0 = time.time()
    try:
        resp = requests.request(
            method=method.upper(),
            url=url,
            headers=_dify_headers(),
            data=(json.dumps(payload) if payload is not None else None),
            timeout=60,
            verify=not DIFY_INSECURE,
        )
    except requests.RequestException as e:
        raise HTTPException(status_code=502, detail=f"Cannot reach Dify: {e}")
    cost = (time.time() - t0) * 1000
    body_txt = resp.text or ""
    logger.info(f"[dify-block] {method.upper()} {url} -> {resp.status_code} ({cost:.1f} ms)")
    try:
        body_json = resp.json()
    except Exception:
        body_json = None
    return resp.status_code, body_txt, body_json

def _dify_call_blocking(message: str, system_prompt: str,
                         conversation_id: Optional[str], user_id: str) -> Dict[str, Any]:
    """
    调用 Dify 的阻塞模式（blocking）接口，返回完整回答。此函数与 app_voice_dify
    中的 _call_dify 等价。
    """
    base_v1 = _dify_normalize_base(DIFY_API_BASE)
    payload = {
        "inputs": {"prompt": system_prompt or ""},
        "query": message,
        "response_mode": "blocking",
        "conversation_id": conversation_id,
        "user": user_id,
    }
    url1 = _dify_join_url(base_v1, "chat-messages")
    code, text, js = _dify_request_json("POST", url1, payload)
    if 200 <= code < 300 and isinstance(js, dict):
        js["_endpoint"] = url1
        return js
    if code in (404, 405):
        url2 = _dify_join_url(base_v1, "completion-messages")
        code2, text2, js2 = _dify_request_json("POST", url2, payload)
        if 200 <= code2 < 300 and isinstance(js2, dict):
            js2["_endpoint"] = url2
            return js2
        raise HTTPException(status_code=502, detail=f"Dify error {code2} at {url2}: {text2[:400]}")
    raise HTTPException(status_code=502, detail=f"Dify error {code} at {url1}: {text[:400]}")

# ================== 日志 ==================
logger = logging.getLogger("serve")
logging.basicConfig(
    level=logging.DEBUG if PRINT_DEBUG else logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

# 简单内存会话： user_id -> {"system_prompt": str, "conversation_id": str|None}
_SESS: Dict[str, Dict[str, Any]] = {}
# 在线 WS： user_id -> 列表[WebSocket]（把 llm_partial / asr_partial 推给前端）
_WS: Dict[str, List[WebSocket]] = {}
# 当前每个用户正在进行的 TTS 流式合成数量，用于在 ASR 层过滤流式回答过程中出现的 asr_final 事件。
# 当 _TTS_ACTIVE[user_id] > 0 时，talk_ws 不会向前端转发 asr_final，避免大模型回答被误作为新的输入。
_TTS_ACTIVE: Dict[str, int] = {}
_SESS_LOCK = threading.RLock()


def _sess_get(user_id: str) -> Dict[str, Any]:
    with _SESS_LOCK:
        s = _SESS.get(user_id) or {"system_prompt": "", "conversation_id": None}
        _SESS[user_id] = s
        return s


def _sess_set(user_id: str, **kv):
    with _SESS_LOCK:
        s = _SESS.get(user_id) or {}
        s.update(kv)
        _SESS[user_id] = s


def dify_stream_chat(query: str, sys_prompt: str, conversation_id: Optional[str], user_id: str):
    """
    以 SSE 形式流式读取 Dify token。不同版本字段不同，这里做了兼容：

    - 优先读取 obj["answer"], 其次 obj["data"]["content"], 再其次 obj["token"]
    - 如果带有 conversation_id 字段则回传 'conv' 事件

    使用统一的 DIFY_API_BASE/DIFY_API_KEY 进行请求，以便支持自定义 prompt 变量。
    """
    # 必要配置检查
    if not DIFY_API_BASE or not DIFY_API_KEY:
        raise RuntimeError("DIFY_API_BASE / DIFY_API_KEY 未配置")

    base_v1 = _dify_normalize_base(DIFY_API_BASE)
    # 按顺序尝试 chat-messages 和 completion-messages 两个 endpoint
    endpoints = ["chat-messages", "completion-messages"]
    # 构建请求 payload
    payload = {
        "inputs": {"prompt": sys_prompt or ""},
        "query": query,
        "user": user_id,
        "response_mode": "streaming",
    }
    if conversation_id:
        payload["conversation_id"] = conversation_id

    for ep in endpoints:
        url = _dify_join_url(base_v1, ep)
        headers = {
            "Authorization": f"Bearer {DIFY_API_KEY}",
            "Accept": "text/event-stream",
            "Content-Type": "application/json",
        }
        try:
            with requests.post(url, headers=headers, json=payload, stream=True, timeout=600, verify=not DIFY_INSECURE) as r:
                # 对于 404 或 405 ，尝试下一个 endpoint
                if r.status_code in (404, 405):
                    continue
                # 其他非 2xx 直接报错
                r.raise_for_status()
                for line in r.iter_lines(decode_unicode=True):
                    if not line:
                        continue
                    if line.startswith("data:"):
                        data = line[5:].strip()
                        if data == "[DONE]":
                            yield {"event": "done"}
                            break
                        try:
                            obj = json.loads(data)
                        except Exception:
                            continue
                        if "conversation_id" in obj:
                            yield {"event": "conv", "id": obj["conversation_id"]}
                        token = obj.get("answer") or obj.get("data", {}).get("content") or obj.get("token")
                        if token:
                            yield {"event": "token", "text": token}
                # 结束流式后返回
                return
        except requests.RequestException:
            continue
    # 如果所有 endpoint 都失败
    raise RuntimeError("Cannot reach Dify streaming API")


# 句缓冲：把 token 流汇聚成“完整句”，遇到强标点（可选弱标点）就 flush
SENT_STRONG = "，,、；;：:。！？!?"
SENT_WEAK = "，,、；;：:"
USE_WEAK = os.getenv("SPLIT_USE_WEAK", "0") == "1"


def iter_sentences_from_tokens(tokens_iter):
    buf = []
    punct = SENT_STRONG + (SENT_WEAK if USE_WEAK else "")
    for ev in tokens_iter:
        et = ev.get("event")
        if et == "conv":
            yield {"type": "conv", "id": ev["id"]}
        elif et == "token":
            t = ev.get("text", "")
            if not t:
                continue
            buf.append(t)
            # 看末尾 3 个字符是否含标点，触发切句
            if any(p in "".join(buf)[-3:] for p in punct):
                sent = "".join(buf).strip()
                if sent:
                    yield {"type": "sent", "text": sent}
                buf = []
        elif et == "done":
            break
    tail = "".join(buf).strip()
    if tail:
        yield {"type": "sent", "text": tail}


def _mk_req_id() -> str:
    return uuid.uuid4().hex[:12]


# ================== HTTP 持久连接（CosyVoice） ==================
def _build_session() -> requests.Session:
    s = requests.Session()
    retry = Retry(
        total=2,
        backoff_factor=0.2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["POST"],
    )
    adapter = HTTPAdapter(pool_connections=16, pool_maxsize=32, max_retries=retry)
    s.mount("http://", adapter)
    s.mount("https://", adapter)
    s.headers.update({"Connection": "keep-alive"})
    return s


COSY_SESSION = _build_session()
_last_cosy_ts = 0.0

# ================== FastAPI 应用 ==================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(BASE_DIR, "static")
DATA_DIR = os.path.join(BASE_DIR, "data")
DEFAULT_INDEX_HTML = os.path.join(BASE_DIR, "web.html")

# ================== 空间/音频生成代理配置 ==================
HUNYUAN_WORLD_BASE = os.getenv("HUNYUAN_WORLD_BASE", "http://192.168.8.203:8001").rstrip("/")
MODEL3D_BASE = os.getenv("MODEL3D_BASE", "https://3d.app.xdo.icu:443").rstrip("/")
COMFYUI_BASE = os.getenv("COMFYUI_BASE", "https://comfyui.app.xdo.icu").rstrip("/")
EMOTION_SERVICE_BASE = os.getenv("EMOTION_SERVICE_BASE", "http://127.0.0.1:9011").rstrip("/")
COMFYUI_SONG_WORKFLOW_PATH = os.getenv("COMFYUI_SONG_WORKFLOW_PATH", os.path.join(BASE_DIR, "HeartMula(1).json"))
COMFYUI_TIMEOUT_S = float(os.getenv("COMFYUI_TIMEOUT_S", "600"))
GENERATED_DIR = os.getenv("GENERATED_DIR", os.path.join(DATA_DIR, "generated"))
SPACE_DOWNLOAD_DIR = os.path.join(GENERATED_DIR, "space")
AUDIO_DOWNLOAD_DIR = os.path.join(GENERATED_DIR, "audio")
MODEL3D_DOWNLOAD_DIR = os.path.join(GENERATED_DIR, "model3d")
SONG_DOWNLOAD_DIR = os.path.join(GENERATED_DIR, "song")
os.makedirs(SPACE_DOWNLOAD_DIR, exist_ok=True)
os.makedirs(AUDIO_DOWNLOAD_DIR, exist_ok=True)
os.makedirs(MODEL3D_DOWNLOAD_DIR, exist_ok=True)
os.makedirs(SONG_DOWNLOAD_DIR, exist_ok=True)
DOWNLOAD_POLL_INTERVAL_S = float(os.getenv("DOWNLOAD_POLL_INTERVAL_S", "2.5"))
DOWNLOAD_TIMEOUT_S = float(os.getenv("DOWNLOAD_TIMEOUT_S", "900"))
_PROXY_TASK_KIND: Dict[str, str] = {}

app = FastAPI(title="Voice Clone Server (FunASR + CosyVoice)")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], allow_credentials=True,
    allow_methods=["*"], allow_headers=["*"]
)
os.makedirs(STATIC_DIR, exist_ok=True)
os.makedirs(DATA_DIR, exist_ok=True)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


# --- 生产级基础鉴权配置 ---
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="login")
AUTH_DB_LOCK = threading.RLock()
os.makedirs(os.path.dirname(AUTH_DB_PATH), exist_ok=True)


class LoginRequest(BaseModel):
    username: str
    password: str


class CreateUserRequest(BaseModel):
    username: str
    password: str
    role: str = "user"
    is_active: bool = True


class UpdateUserRequest(BaseModel):
    role: Optional[str] = None
    password: Optional[str] = None
    is_active: Optional[bool] = None


class CreateApiModuleRequest(BaseModel):
    code: str
    name: str
    category: str = "other"
    method: str = "GET"
    path: str
    description: str = ""
    auth_mode: str = "token"
    is_enabled: bool = True


class UpdateApiModuleRequest(BaseModel):
    code: Optional[str] = None
    name: Optional[str] = None
    category: Optional[str] = None
    method: Optional[str] = None
    path: Optional[str] = None
    description: Optional[str] = None
    auth_mode: Optional[str] = None
    is_enabled: Optional[bool] = None


class CreateApiKeyRequest(BaseModel):
    name: str
    description: str = ""
    allowed_modules: List[str] = []
    is_active: bool = True
    expires_at: Optional[int] = None


class UpdateApiKeyRequest(BaseModel):
    name: Optional[str] = None
    description: Optional[str] = None
    allowed_modules: Optional[List[str]] = None
    is_active: Optional[bool] = None
    expires_at: Optional[int] = None


class CreateOpenApiClientRequest(BaseModel):
    name: str
    remark: str = ""
    status: str = "active"


class UpdateOpenApiClientRequest(BaseModel):
    name: Optional[str] = None
    remark: Optional[str] = None
    status: Optional[str] = None


class CreateOpenApiKeyRequest(BaseModel):
    client_id: int
    name: str
    allowed_modules: List[str] = []
    status: str = "active"
    expires_at: Optional[int] = None


class UpdateOpenApiKeyRequest(BaseModel):
    client_id: Optional[int] = None
    name: Optional[str] = None
    allowed_modules: Optional[List[str]] = None
    status: Optional[str] = None
    expires_at: Optional[int] = None


class OpenApiTtsRequest(BaseModel):
    spk_id: str
    text: str


class OpenApiChatRequest(BaseModel):
    message: str
    system_prompt: str = ""
    conversation_id: Optional[str] = None
    user_id: Optional[str] = None


class OpenApiSongJobRequest(BaseModel):
    tags: str
    lyrics: str
    song_name: str = ""
    duration_seconds: Optional[int] = None
    seed: Optional[int] = None
    temperature: Optional[float] = None
    top_k: Optional[int] = None
    cfg_scale: Optional[float] = None


SYSTEM_API_MODULES: List[Dict[str, Any]] = [
    {"code": "auth_login", "name": "账号登录", "category": "auth", "method": "POST", "path": "/login", "description": "控制台账号密码登录。", "auth_mode": "public"},
    {"code": "auth_profile", "name": "当前用户信息", "category": "auth", "method": "GET", "path": "/auth/me", "description": "获取当前登录用户信息。", "auth_mode": "token"},
    {"code": "speaker_list", "name": "声纹列表", "category": "voice", "method": "GET", "path": "/speakers", "description": "读取已注册声纹列表。", "auth_mode": "token"},
    {"code": "speaker_register", "name": "声纹注册", "category": "voice", "method": "POST", "path": "/speakers/register", "description": "上传参考音频并注册声纹。", "auth_mode": "admin"},
    {"code": "speaker_detail", "name": "声纹详情", "category": "voice", "method": "GET", "path": "/speakers/{spk_id}", "description": "读取单个声纹详情。", "auth_mode": "token"},
    {"code": "speaker_update", "name": "更新声纹提示词", "category": "voice", "method": "PUT", "path": "/speakers/{spk_id}", "description": "更新声纹提示词。", "auth_mode": "admin"},
    {"code": "speaker_rename", "name": "重命名声纹", "category": "voice", "method": "PUT", "path": "/speakers/{spk_id}/rename", "description": "修改声纹 ID。", "auth_mode": "admin"},
    {"code": "speaker_delete", "name": "删除声纹", "category": "voice", "method": "DELETE", "path": "/speakers/{spk_id}", "description": "删除已注册声纹。", "auth_mode": "admin"},
    {"code": "tts_synthesize", "name": "语音合成", "category": "voice", "method": "POST", "path": "/synthesize", "description": "非流式语音合成。", "auth_mode": "token"},
    {"code": "tts_stream", "name": "流式语音合成", "category": "voice", "method": "POST", "path": "/synthesize_stream", "description": "流式语音合成输出。", "auth_mode": "token"},
    {"code": "clone_voice", "name": "声纹克隆", "category": "voice", "method": "POST", "path": "/clone", "description": "同步声纹克隆接口。", "auth_mode": "token"},
    {"code": "clone_voice_stream", "name": "流式声纹克隆", "category": "voice", "method": "POST", "path": "/clone_stream", "description": "流式声纹克隆接口。", "auth_mode": "token"},
    {"code": "chat_send", "name": "文本对话", "category": "chat", "method": "POST", "path": "/chat/send", "description": "阻塞式文本对话。", "auth_mode": "token"},
    {"code": "chat_params", "name": "对话参数", "category": "chat", "method": "GET", "path": "/chat/params", "description": "读取当前对话参数。", "auth_mode": "public"},
    {"code": "chat_start", "name": "对话初始化", "category": "chat", "method": "POST", "path": "/chat/start", "description": "初始化会话上下文。", "auth_mode": "token"},
    {"code": "chat_tts_stream", "name": "问答并语音播报", "category": "chat", "method": "POST", "path": "/chat/ask_tts_stream", "description": "对话结果转语音流。", "auth_mode": "token"},
    {"code": "space_generate", "name": "空间生成", "category": "virtual", "method": "POST", "path": "/proxy/generate_space_only", "description": "文本生成空间场景。", "auth_mode": "token"},
    {"code": "space_generate_image", "name": "图生空间", "category": "virtual", "method": "POST", "path": "/proxy/generate_scene_from_image", "description": "由图片生成空间场景。", "auth_mode": "token"},
    {"code": "space_tasks", "name": "空间任务列表", "category": "virtual", "method": "GET", "path": "/proxy/tasks", "description": "读取空间任务列表。", "auth_mode": "token"},
    {"code": "space_task_detail", "name": "空间任务详情", "category": "virtual", "method": "GET", "path": "/proxy/tasks/{task_id}", "description": "读取空间任务详情。", "auth_mode": "token"},
    {"code": "music_generate", "name": "音频生成", "category": "virtual", "method": "POST", "path": "/proxy/generate_music_only", "description": "生成环境音或背景音乐。", "auth_mode": "token"},
    {"code": "song_generate", "name": "歌曲生成", "category": "virtual", "method": "POST", "path": "/proxy/generate_song", "description": "调用 ComfyUI 工作流生成歌曲。", "auth_mode": "token"},
    {"code": "song_list", "name": "歌曲历史", "category": "virtual", "method": "GET", "path": "/proxy/songs", "description": "读取歌曲历史列表。", "auth_mode": "token"},
    {"code": "song_detail", "name": "歌曲详情", "category": "virtual", "method": "GET", "path": "/proxy/songs/{task_id}", "description": "读取歌曲详情。", "auth_mode": "token"},
    {"code": "model3d_generate", "name": "3D 模型生成", "category": "virtual", "method": "POST", "path": "/proxy/generate_3d_model", "description": "上传图片生成 3D 模型。", "auth_mode": "token"},
    {"code": "model3d_list", "name": "3D 模型历史", "category": "virtual", "method": "GET", "path": "/proxy/models", "description": "读取 3D 模型任务列表。", "auth_mode": "token"},
    {"code": "model3d_detail", "name": "3D 模型详情", "category": "virtual", "method": "GET", "path": "/proxy/models/{task_id}", "description": "读取 3D 模型任务详情。", "auth_mode": "token"},
    {"code": "emotion_analyze", "name": "连续情绪识别", "category": "emotion", "method": "POST", "path": "/proxy/emotion/analyze", "description": "上传视频分析情绪时间线。", "auth_mode": "token"},
    {"code": "download_local", "name": "任务文件下载", "category": "download", "method": "GET", "path": "/downloads/{task_kind}/{task_id}/{filename}", "description": "下载平台生成的本地文件。", "auth_mode": "token"},
]

OPENAPI_SERVICE_MODULES: List[Dict[str, Any]] = [
    {"code": "tts", "name": "语音合成", "category": "voice", "method": "POST", "path": "/xembodied/v1/tts", "description": "第三方调用文本转语音。", "is_async": 0},
    {"code": "chat", "name": "文本对话", "category": "chat", "method": "POST", "path": "/xembodied/v1/chat", "description": "第三方调用阻塞式文本问答。", "is_async": 0},
    {"code": "song_jobs", "name": "歌曲生成任务", "category": "music", "method": "POST", "path": "/xembodied/v1/song/jobs", "description": "提交歌曲生成异步任务。", "is_async": 1},
    {"code": "jobs_read", "name": "任务状态查询", "category": "jobs", "method": "GET", "path": "/xembodied/v1/jobs/{job_id}", "description": "查询开放平台异步任务状态与结果。", "is_async": 1},
]


def _auth_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(AUTH_DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def _validate_username(username: str) -> str:
    value = (username or "").strip()
    if not re.fullmatch(r"[A-Za-z0-9_.-]{3,32}", value):
        raise HTTPException(status_code=400, detail="用户名需为 3-32 位，可包含字母、数字、点、下划线或短横线")
    return value


def _validate_password(password: str, *, allow_empty: bool = False) -> str:
    value = password or ""
    if allow_empty and value == "":
        return value
    if len(value) < 6:
        raise HTTPException(status_code=400, detail="密码至少需要 6 位")
    return value


def _password_hash(password: str, salt: Optional[bytes] = None) -> str:
    salt = salt or os.urandom(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, PWD_HASH_ITERATIONS)
    return "pbkdf2_sha256${}${}${}".format(
        PWD_HASH_ITERATIONS,
        base64.urlsafe_b64encode(salt).decode("ascii"),
        base64.urlsafe_b64encode(digest).decode("ascii"),
    )


def _password_verify(password: str, stored_hash: str) -> bool:
    try:
        scheme, iter_s, salt_b64, hash_b64 = stored_hash.split("$", 3)
        if scheme != "pbkdf2_sha256":
            return False
        salt = base64.urlsafe_b64decode(salt_b64.encode("ascii"))
        expected = base64.urlsafe_b64decode(hash_b64.encode("ascii"))
        actual = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, int(iter_s))
        return hmac.compare_digest(actual, expected)
    except Exception:
        return False


def _token_b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")


def _token_unb64(data: str) -> bytes:
    padding = "=" * ((4 - len(data) % 4) % 4)
    return base64.urlsafe_b64decode((data + padding).encode("ascii"))


def _public_user(row: sqlite3.Row) -> Dict[str, Any]:
    return {
        "id": row["id"],
        "username": row["username"],
        "role": row["role"],
        "is_active": bool(row["is_active"]),
    }


def _get_user_by_username(username: str) -> Optional[sqlite3.Row]:
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            return conn.execute(
                "SELECT id, username, password_hash, role, is_active FROM users WHERE username = ?",
                (username,),
            ).fetchone()
        finally:
            conn.close()


def _get_user_by_id(user_id: int) -> Optional[sqlite3.Row]:
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            return conn.execute(
                "SELECT id, username, password_hash, role, is_active FROM users WHERE id = ?",
                (user_id,),
            ).fetchone()
        finally:
            conn.close()


def _list_users() -> List[Dict[str, Any]]:
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            rows = conn.execute(
                """
                SELECT id, username, role, is_active, created_at, updated_at, last_login_at
                FROM users
                ORDER BY id ASC
                """
            ).fetchall()
            return [
                {
                    "id": row["id"],
                    "username": row["username"],
                    "role": row["role"],
                    "is_active": bool(row["is_active"]),
                    "created_at": row["created_at"],
                    "updated_at": row["updated_at"],
                    "last_login_at": row["last_login_at"],
                }
                for row in rows
            ]
        finally:
            conn.close()


def _count_active_admins() -> int:
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            row = conn.execute(
                "SELECT COUNT(1) AS c FROM users WHERE role = 'admin' AND is_active = 1"
            ).fetchone()
            return int(row["c"] or 0)
        finally:
            conn.close()


def _create_user(username: str, password: str, role: str = "user", is_active: bool = True) -> int:
    now = int(time.time())
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            cur = conn.execute(
                """
                INSERT INTO users (username, password_hash, role, is_active, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (username, _password_hash(password), role, 1 if is_active else 0, now, now),
            )
            conn.commit()
            return int(cur.lastrowid)
        finally:
            conn.close()


def _update_user(user_id: int, *, role: Optional[str] = None, password: Optional[str] = None, is_active: Optional[bool] = None):
    updates = []
    params: List[Any] = []
    if role is not None:
        updates.append("role = ?")
        params.append(role)
    if password is not None:
        updates.append("password_hash = ?")
        params.append(_password_hash(password))
    if is_active is not None:
        updates.append("is_active = ?")
        params.append(1 if is_active else 0)
    if not updates:
        return
    updates.append("updated_at = ?")
    params.append(int(time.time()))
    params.append(user_id)
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            conn.execute(f"UPDATE users SET {', '.join(updates)} WHERE id = ?", tuple(params))
            conn.commit()
        finally:
            conn.close()


def _delete_user(user_id: int):
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            conn.execute("DELETE FROM users WHERE id = ?", (user_id,))
            conn.commit()
        finally:
            conn.close()


def _public_api_module(row: sqlite3.Row) -> Dict[str, Any]:
    return {
        "id": row["id"],
        "code": row["code"],
        "name": row["name"],
        "category": row["category"],
        "method": row["method"],
        "path": row["path"],
        "description": row["description"],
        "auth_mode": row["auth_mode"],
        "is_enabled": bool(row["is_enabled"]),
        "source": row["source"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def _public_api_key(row: sqlite3.Row) -> Dict[str, Any]:
    try:
        allowed_modules = json.loads(row["allowed_modules"] or "[]")
    except Exception:
        allowed_modules = []
    return {
        "id": row["id"],
        "name": row["name"],
        "api_key": row["api_key"],
        "description": row["description"],
        "allowed_modules": allowed_modules,
        "is_active": bool(row["is_active"]),
        "expires_at": row["expires_at"],
        "last_used_at": row["last_used_at"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def _list_api_modules() -> List[Dict[str, Any]]:
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            rows = conn.execute(
                """
                SELECT id, code, name, category, method, path, description, auth_mode, is_enabled, source, created_at, updated_at
                FROM api_modules
                ORDER BY category ASC, method ASC, path ASC, id ASC
                """
            ).fetchall()
            return [_public_api_module(row) for row in rows]
        finally:
            conn.close()


def _get_api_module(module_id: int) -> Optional[sqlite3.Row]:
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            return conn.execute(
                """
                SELECT id, code, name, category, method, path, description, auth_mode, is_enabled, source, created_at, updated_at
                FROM api_modules WHERE id = ?
                """,
                (module_id,),
            ).fetchone()
        finally:
            conn.close()


def _create_api_module(data: Dict[str, Any], source: str = "manual") -> int:
    now = int(time.time())
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            cur = conn.execute(
                """
                INSERT INTO api_modules (code, name, category, method, path, description, auth_mode, is_enabled, source, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    data["code"],
                    data["name"],
                    data.get("category") or "other",
                    data.get("method") or "GET",
                    data["path"],
                    data.get("description") or "",
                    data.get("auth_mode") or "token",
                    1 if data.get("is_enabled", True) else 0,
                    source,
                    now,
                    now,
                ),
            )
            conn.commit()
            return int(cur.lastrowid)
        except sqlite3.IntegrityError:
            raise HTTPException(status_code=409, detail="API 模块编码已存在")
        finally:
            conn.close()


def _update_api_module(module_id: int, data: Dict[str, Any]):
    updates = []
    params: List[Any] = []
    for field in ("code", "name", "category", "method", "path", "description", "auth_mode"):
        if field in data and data[field] is not None:
            updates.append(f"{field} = ?")
            params.append(data[field])
    if "is_enabled" in data and data["is_enabled"] is not None:
        updates.append("is_enabled = ?")
        params.append(1 if data["is_enabled"] else 0)
    if not updates:
        return
    updates.append("updated_at = ?")
    params.append(int(time.time()))
    params.append(module_id)
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            conn.execute(f"UPDATE api_modules SET {', '.join(updates)} WHERE id = ?", tuple(params))
            conn.commit()
        finally:
            conn.close()


def _delete_api_module(module_id: int):
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            conn.execute("DELETE FROM api_modules WHERE id = ?", (module_id,))
            conn.commit()
        finally:
            conn.close()


def _list_api_keys() -> List[Dict[str, Any]]:
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            rows = conn.execute(
                """
                SELECT id, name, api_key, description, allowed_modules, is_active, expires_at, last_used_at, created_at, updated_at
                FROM api_keys
                ORDER BY id DESC
                """
            ).fetchall()
            return [_public_api_key(row) for row in rows]
        finally:
            conn.close()


def _get_api_key(key_id: int) -> Optional[sqlite3.Row]:
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            return conn.execute(
                """
                SELECT id, name, api_key, description, allowed_modules, is_active, expires_at, last_used_at, created_at, updated_at
                FROM api_keys WHERE id = ?
                """,
                (key_id,),
            ).fetchone()
        finally:
            conn.close()


def _issue_api_key_value() -> str:
    return "emb_" + secrets.token_urlsafe(24)


def _create_api_key(name: str, description: str, allowed_modules: List[str], is_active: bool, expires_at: Optional[int]) -> int:
    now = int(time.time())
    api_key = _issue_api_key_value()
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            cur = conn.execute(
                """
                INSERT INTO api_keys (name, api_key, description, allowed_modules, is_active, expires_at, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    name,
                    api_key,
                    description,
                    json.dumps(allowed_modules, ensure_ascii=False),
                    1 if is_active else 0,
                    expires_at,
                    now,
                    now,
                ),
            )
            conn.commit()
            return int(cur.lastrowid)
        except sqlite3.IntegrityError:
            raise HTTPException(status_code=409, detail="API 密钥生成失败，请重试")
        finally:
            conn.close()


def _update_api_key(key_id: int, data: Dict[str, Any]):
    updates = []
    params: List[Any] = []
    for field in ("name", "description", "expires_at"):
        if field in data and data[field] is not None:
            updates.append(f"{field} = ?")
            params.append(data[field])
    if "allowed_modules" in data and data["allowed_modules"] is not None:
        updates.append("allowed_modules = ?")
        params.append(json.dumps(data["allowed_modules"], ensure_ascii=False))
    if "is_active" in data and data["is_active"] is not None:
        updates.append("is_active = ?")
        params.append(1 if data["is_active"] else 0)
    if not updates:
        return
    updates.append("updated_at = ?")
    params.append(int(time.time()))
    params.append(key_id)
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            conn.execute(f"UPDATE api_keys SET {', '.join(updates)} WHERE id = ?", tuple(params))
            conn.commit()
        finally:
            conn.close()


def _delete_api_key(key_id: int):
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            conn.execute("DELETE FROM api_keys WHERE id = ?", (key_id,))
            conn.commit()
        finally:
            conn.close()


def _now_ts() -> int:
    return int(time.time())


def _now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime())


def _row_get(row: Optional[sqlite3.Row], key: str, default: Any = None) -> Any:
    if row is None:
        return default
    try:
        return row[key]
    except Exception:
        return default


def _ensure_sqlite_column(conn: sqlite3.Connection, table_name: str, column_name: str, column_sql: str):
    columns = conn.execute(f"PRAGMA table_info({table_name})").fetchall()
    existing = {str(item["name"]) for item in columns}
    if column_name not in existing:
        conn.execute(f"ALTER TABLE {table_name} ADD COLUMN {column_name} {column_sql}")


def _hash_openapi_secret(secret: str) -> str:
    return hashlib.sha256(f"{TOKEN_SIGNING_KEY}:{secret}".encode("utf-8")).hexdigest()


def _generate_openapi_secret() -> str:
    return "emb_live_" + secrets.token_urlsafe(24)


def _mask_openapi_secret(secret_or_prefix: str) -> str:
    value = (secret_or_prefix or "").strip()
    if not value:
        return ""
    if len(value) <= 12:
        return value[:4] + "****"
    return value[:8] + "****" + value[-4:]


def _public_openapi_client(row: sqlite3.Row) -> Dict[str, Any]:
    return {
        "id": row["id"],
        "name": row["name"],
        "status": row["status"],
        "remark": row["remark"],
        "owner_user_id": _row_get(row, "owner_user_id"),
        "owner_username": _row_get(row, "owner_username", ""),
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def _public_openapi_module(row: sqlite3.Row) -> Dict[str, Any]:
    return {
        "id": row["id"],
        "code": row["code"],
        "name": row["name"],
        "category": row["category"],
        "method": row["method"],
        "path": row["path"],
        "description": row["description"],
        "is_async": bool(row["is_async"]),
        "enabled": bool(row["enabled"]),
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def _list_openapi_clients(owner_user_id: Optional[int] = None) -> List[Dict[str, Any]]:
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            sql = """
                SELECT c.id, c.name, c.status, c.remark, c.owner_user_id, c.created_at, c.updated_at,
                       u.username AS owner_username
                FROM openapi_clients c
                LEFT JOIN users u ON u.id = c.owner_user_id
            """
            params: List[Any] = []
            if owner_user_id is not None:
                sql += " WHERE c.owner_user_id = ?"
                params.append(owner_user_id)
            sql += " ORDER BY c.id DESC"
            rows = conn.execute(sql, tuple(params)).fetchall()
            return [_public_openapi_client(row) for row in rows]
        finally:
            conn.close()


def _get_openapi_client(client_id: int, owner_user_id: Optional[int] = None) -> Optional[sqlite3.Row]:
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            sql = """
                SELECT c.id, c.name, c.status, c.remark, c.owner_user_id, c.created_at, c.updated_at,
                       u.username AS owner_username
                FROM openapi_clients c
                LEFT JOIN users u ON u.id = c.owner_user_id
                WHERE c.id = ?
            """
            params: List[Any] = [client_id]
            if owner_user_id is not None:
                sql += " AND c.owner_user_id = ?"
                params.append(owner_user_id)
            return conn.execute(sql, tuple(params)).fetchone()
        finally:
            conn.close()


def _create_openapi_client(name: str, remark: str, status: str, owner_user_id: Optional[int]) -> int:
    now = _now_ts()
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            cur = conn.execute(
                """
                INSERT INTO openapi_clients (name, status, remark, owner_user_id, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (name, status, remark, owner_user_id, now, now),
            )
            conn.commit()
            return int(cur.lastrowid)
        finally:
            conn.close()


def _update_openapi_client(client_id: int, data: Dict[str, Any]):
    updates = []
    params: List[Any] = []
    for field in ("name", "status", "remark"):
        if field in data and data[field] is not None:
            updates.append(f"{field} = ?")
            params.append(data[field])
    if not updates:
        return
    updates.append("updated_at = ?")
    params.append(_now_ts())
    params.append(client_id)
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            conn.execute(f"UPDATE openapi_clients SET {', '.join(updates)} WHERE id = ?", tuple(params))
            conn.commit()
        finally:
            conn.close()


def _delete_openapi_client(client_id: int):
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            conn.execute("DELETE FROM openapi_key_modules WHERE key_id IN (SELECT id FROM openapi_keys WHERE client_id = ?)", (client_id,))
            conn.execute("DELETE FROM openapi_keys WHERE client_id = ?", (client_id,))
            conn.execute("DELETE FROM openapi_clients WHERE id = ?", (client_id,))
            conn.commit()
        finally:
            conn.close()


def _list_openapi_modules() -> List[Dict[str, Any]]:
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            rows = conn.execute(
                """
                SELECT id, code, name, category, method, path, description, is_async, enabled, created_at, updated_at
                FROM openapi_modules
                WHERE enabled = 1
                ORDER BY category ASC, id ASC
                """
            ).fetchall()
            return [_public_openapi_module(row) for row in rows]
        finally:
            conn.close()


def _list_openapi_key_modules(key_id: int) -> List[str]:
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            rows = conn.execute(
                "SELECT module_code FROM openapi_key_modules WHERE key_id = ? ORDER BY module_code ASC",
                (key_id,),
            ).fetchall()
            return [str(row["module_code"]) for row in rows]
        finally:
            conn.close()


def _public_openapi_key(row: sqlite3.Row, allowed_modules: Optional[List[str]] = None, include_secret: bool = False, plain_secret: str = "") -> Dict[str, Any]:
    modules = allowed_modules if allowed_modules is not None else _list_openapi_key_modules(int(row["id"]))
    data = {
        "id": row["id"],
        "client_id": row["client_id"],
        "client_name": row["client_name"],
        "owner_user_id": _row_get(row, "owner_user_id"),
        "owner_username": _row_get(row, "owner_username", ""),
        "name": row["name"],
        "key_prefix": row["key_prefix"],
        "key_preview": _mask_openapi_secret(row["key_prefix"]),
        "status": row["status"],
        "expires_at": row["expires_at"],
        "last_used_at": row["last_used_at"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "allowed_modules": modules,
    }
    if include_secret and plain_secret:
        data["api_key"] = plain_secret
    return data


def _get_openapi_key_row(key_id: int, owner_user_id: Optional[int] = None) -> Optional[sqlite3.Row]:
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            sql = """
                SELECT k.id, k.client_id, c.name AS client_name, c.owner_user_id, u.username AS owner_username,
                       k.name, k.key_prefix, k.secret_hash, k.status, k.expires_at, k.last_used_at, k.created_at, k.updated_at
                FROM openapi_keys k
                JOIN openapi_clients c ON c.id = k.client_id
                LEFT JOIN users u ON u.id = c.owner_user_id
                WHERE k.id = ?
            """
            params: List[Any] = [key_id]
            if owner_user_id is not None:
                sql += " AND c.owner_user_id = ?"
                params.append(owner_user_id)
            return conn.execute(sql, tuple(params)).fetchone()
        finally:
            conn.close()


def _list_openapi_keys(owner_user_id: Optional[int] = None) -> List[Dict[str, Any]]:
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            sql = """
                SELECT k.id, k.client_id, c.name AS client_name, c.owner_user_id, u.username AS owner_username,
                       k.name, k.key_prefix, k.secret_hash, k.status, k.expires_at, k.last_used_at, k.created_at, k.updated_at
                FROM openapi_keys k
                JOIN openapi_clients c ON c.id = k.client_id
                LEFT JOIN users u ON u.id = c.owner_user_id
            """
            params: List[Any] = []
            if owner_user_id is not None:
                sql += " WHERE c.owner_user_id = ?"
                params.append(owner_user_id)
            sql += " ORDER BY k.id DESC"
            rows = conn.execute(sql, tuple(params)).fetchall()
            return [_public_openapi_key(row) for row in rows]
        finally:
            conn.close()


def _replace_openapi_key_modules(conn: sqlite3.Connection, key_id: int, allowed_modules: List[str]):
    conn.execute("DELETE FROM openapi_key_modules WHERE key_id = ?", (key_id,))
    for module_code in sorted(set([str(code).strip() for code in allowed_modules if str(code).strip()])):
        conn.execute(
            "INSERT INTO openapi_key_modules (key_id, module_code, created_at) VALUES (?, ?, ?)",
            (key_id, module_code, _now_ts()),
        )


def _create_openapi_key(client_id: int, name: str, allowed_modules: List[str], status: str, expires_at: Optional[int]) -> Tuple[int, str]:
    now = _now_ts()
    secret = _generate_openapi_secret()
    prefix = secret[:16]
    hashed = _hash_openapi_secret(secret)
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            cur = conn.execute(
                """
                INSERT INTO openapi_keys (client_id, name, key_prefix, secret_hash, status, expires_at, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (client_id, name, prefix, hashed, status, expires_at, now, now),
            )
            key_id = int(cur.lastrowid)
            _replace_openapi_key_modules(conn, key_id, allowed_modules)
            conn.commit()
            return key_id, secret
        finally:
            conn.close()


def _update_openapi_key(key_id: int, data: Dict[str, Any]):
    updates = []
    params: List[Any] = []
    for field in ("client_id", "name", "status", "expires_at"):
        if field in data and data[field] is not None:
            updates.append(f"{field} = ?")
            params.append(data[field])
    if updates:
        updates.append("updated_at = ?")
        params.append(_now_ts())
        params.append(key_id)
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            if updates:
                conn.execute(f"UPDATE openapi_keys SET {', '.join(updates)} WHERE id = ?", tuple(params))
            if "allowed_modules" in data and data["allowed_modules"] is not None:
                _replace_openapi_key_modules(conn, key_id, data["allowed_modules"])
            conn.commit()
        finally:
            conn.close()


def _delete_openapi_key(key_id: int):
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            conn.execute("DELETE FROM openapi_key_modules WHERE key_id = ?", (key_id,))
            conn.execute("DELETE FROM openapi_keys WHERE id = ?", (key_id,))
            conn.commit()
        finally:
            conn.close()


def _touch_openapi_key_last_used(key_id: int):
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            conn.execute("UPDATE openapi_keys SET last_used_at = ?, updated_at = ? WHERE id = ?", (_now_ts(), _now_ts(), key_id))
            conn.commit()
        finally:
            conn.close()


def _get_openapi_key_by_secret(secret: str) -> Optional[sqlite3.Row]:
    hashed = _hash_openapi_secret(secret)
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            return conn.execute(
                """
                SELECT k.id, k.client_id, c.name AS client_name, c.status AS client_status, k.name, k.key_prefix, k.secret_hash, k.status, k.expires_at, k.last_used_at, k.created_at, k.updated_at
                FROM openapi_keys k
                JOIN openapi_clients c ON c.id = k.client_id
                WHERE k.secret_hash = ?
                """,
                (hashed,),
            ).fetchone()
        finally:
            conn.close()


def _is_openapi_key_allowed_module(key_id: int, module_code: str) -> bool:
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            row = conn.execute(
                "SELECT 1 FROM openapi_key_modules WHERE key_id = ? AND module_code = ? LIMIT 1",
                (key_id, module_code),
            ).fetchone()
            return row is not None
        finally:
            conn.close()


def _create_openapi_access_log(key_id: Optional[int], client_id: Optional[int], module_code: str, path: str, method: str, status_code: int, latency_ms: int, ip: str, error_message: str = ""):
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            conn.execute(
                """
                INSERT INTO openapi_access_logs (key_id, client_id, module_code, path, method, status_code, latency_ms, ip, error_message, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (key_id, client_id, module_code, path, method, status_code, latency_ms, ip, error_message[:500], _now_ts()),
            )
            conn.commit()
        finally:
            conn.close()


def _list_openapi_access_logs(limit: int = 50, offset: int = 0, client_id: int = 0, key_id: int = 0, module_code: str = "", status_code: int = 0) -> Dict[str, Any]:
    clauses = []
    params: List[Any] = []
    if client_id > 0:
        clauses.append("l.client_id = ?")
        params.append(client_id)
    if key_id > 0:
        clauses.append("l.key_id = ?")
        params.append(key_id)
    if module_code:
        clauses.append("l.module_code = ?")
        params.append(module_code)
    if status_code > 0:
        clauses.append("l.status_code = ?")
        params.append(status_code)
    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            total_row = conn.execute(
                f"SELECT COUNT(1) AS c FROM openapi_access_logs l {where_sql}",
                tuple(params),
            ).fetchone()
            rows = conn.execute(
                f"""
                SELECT l.id, l.key_id, l.client_id, l.module_code, l.path, l.method, l.status_code, l.latency_ms, l.ip, l.error_message, l.created_at,
                       c.name AS client_name, k.name AS key_name, k.key_prefix
                FROM openapi_access_logs l
                LEFT JOIN openapi_clients c ON c.id = l.client_id
                LEFT JOIN openapi_keys k ON k.id = l.key_id
                {where_sql}
                ORDER BY l.id DESC
                LIMIT ? OFFSET ?
                """,
                tuple(params + [limit, offset]),
            ).fetchall()
            items = []
            for row in rows:
                items.append({
                    "id": row["id"],
                    "key_id": row["key_id"],
                    "key_name": row["key_name"] or "",
                    "key_preview": _mask_openapi_secret(row["key_prefix"] or ""),
                    "client_id": row["client_id"],
                    "client_name": row["client_name"] or "",
                    "module_code": row["module_code"],
                    "path": row["path"],
                    "method": row["method"],
                    "status_code": row["status_code"],
                    "latency_ms": row["latency_ms"],
                    "ip": row["ip"],
                    "error_message": row["error_message"],
                    "created_at": row["created_at"],
                })
            return {"items": items, "total": int(total_row["c"] or 0), "limit": limit, "offset": offset}
        finally:
            conn.close()


def _seed_openapi_modules():
    now = _now_ts()
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            for item in OPENAPI_SERVICE_MODULES:
                existing = conn.execute("SELECT id FROM openapi_modules WHERE code = ?", (item["code"],)).fetchone()
                if existing:
                    conn.execute(
                        """
                        UPDATE openapi_modules
                        SET name = ?, category = ?, method = ?, path = ?, description = ?, is_async = ?, enabled = 1, updated_at = ?
                        WHERE code = ?
                        """,
                        (item["name"], item["category"], item["method"], item["path"], item["description"], item["is_async"], now, item["code"]),
                    )
                else:
                    conn.execute(
                        """
                        INSERT INTO openapi_modules (code, name, category, method, path, description, is_async, enabled, created_at, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
                        """,
                        (item["code"], item["name"], item["category"], item["method"], item["path"], item["description"], item["is_async"], now, now),
                    )
            conn.commit()
        finally:
            conn.close()


def _init_auth_db():
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS users (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    username TEXT NOT NULL UNIQUE,
                    password_hash TEXT NOT NULL,
                    role TEXT NOT NULL CHECK(role IN ('admin', 'user')),
                    is_active INTEGER NOT NULL DEFAULT 1,
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL,
                    last_login_at INTEGER
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS api_modules (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    code TEXT NOT NULL UNIQUE,
                    name TEXT NOT NULL,
                    category TEXT NOT NULL,
                    method TEXT NOT NULL,
                    path TEXT NOT NULL,
                    description TEXT NOT NULL DEFAULT '',
                    auth_mode TEXT NOT NULL DEFAULT 'token',
                    is_enabled INTEGER NOT NULL DEFAULT 1,
                    source TEXT NOT NULL DEFAULT 'manual',
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS api_keys (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL,
                    api_key TEXT NOT NULL UNIQUE,
                    description TEXT NOT NULL DEFAULT '',
                    allowed_modules TEXT NOT NULL DEFAULT '[]',
                    is_active INTEGER NOT NULL DEFAULT 1,
                    expires_at INTEGER,
                    last_used_at INTEGER,
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS openapi_clients (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'active',
                    remark TEXT NOT NULL DEFAULT '',
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS openapi_keys (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    client_id INTEGER NOT NULL,
                    name TEXT NOT NULL,
                    key_prefix TEXT NOT NULL,
                    secret_hash TEXT NOT NULL UNIQUE,
                    status TEXT NOT NULL DEFAULT 'active',
                    expires_at INTEGER,
                    last_used_at INTEGER,
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL,
                    FOREIGN KEY (client_id) REFERENCES openapi_clients(id)
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS openapi_modules (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    code TEXT NOT NULL UNIQUE,
                    name TEXT NOT NULL,
                    category TEXT NOT NULL,
                    method TEXT NOT NULL,
                    path TEXT NOT NULL,
                    description TEXT NOT NULL DEFAULT '',
                    is_async INTEGER NOT NULL DEFAULT 0,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS openapi_key_modules (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    key_id INTEGER NOT NULL,
                    module_code TEXT NOT NULL,
                    created_at INTEGER NOT NULL,
                    UNIQUE(key_id, module_code),
                    FOREIGN KEY (key_id) REFERENCES openapi_keys(id)
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS openapi_access_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    key_id INTEGER,
                    client_id INTEGER,
                    module_code TEXT NOT NULL DEFAULT '',
                    path TEXT NOT NULL,
                    method TEXT NOT NULL,
                    status_code INTEGER NOT NULL,
                    latency_ms INTEGER NOT NULL DEFAULT 0,
                    ip TEXT NOT NULL DEFAULT '',
                    error_message TEXT NOT NULL DEFAULT '',
                    created_at INTEGER NOT NULL
                )
                """
            )
            _ensure_sqlite_column(conn, "openapi_clients", "owner_user_id", "INTEGER")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_openapi_clients_owner_user_id ON openapi_clients(owner_user_id)")
            conn.commit()
        finally:
            conn.close()


def _seed_api_modules():
    now = int(time.time())
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            for item in SYSTEM_API_MODULES:
                existing = conn.execute("SELECT id FROM api_modules WHERE code = ?", (item["code"],)).fetchone()
                if existing:
                    conn.execute(
                        """
                        UPDATE api_modules
                        SET name = ?, category = ?, method = ?, path = ?, description = ?, auth_mode = ?, source = 'system', updated_at = ?
                        WHERE code = ?
                        """,
                        (
                            item["name"],
                            item["category"],
                            item["method"],
                            item["path"],
                            item.get("description") or "",
                            item.get("auth_mode") or "token",
                            now,
                            item["code"],
                        ),
                    )
                else:
                    conn.execute(
                        """
                        INSERT INTO api_modules (code, name, category, method, path, description, auth_mode, is_enabled, source, created_at, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, 1, 'system', ?, ?)
                        """,
                        (
                            item["code"],
                            item["name"],
                            item["category"],
                            item["method"],
                            item["path"],
                            item.get("description") or "",
                            item.get("auth_mode") or "token",
                            now,
                            now,
                        ),
                    )
            conn.commit()
        finally:
            conn.close()


def _ensure_seed_admin():
    admin_user = os.getenv("ADMIN_USER", "admin").strip() or "admin"
    admin_pwd = os.getenv("ADMIN_PWD", "123456")
    if _get_user_by_username(admin_user):
        return
    _create_user(admin_user, admin_pwd, role="admin", is_active=True)
    logger.warning("[auth] seeded default admin user '%s'; change ADMIN_PWD in production", admin_user)


def _issue_access_token(user_row: sqlite3.Row) -> str:
    payload = {
        "uid": user_row["id"],
        "usr": user_row["username"],
        "role": user_row["role"],
        "exp": int(time.time()) + AUTH_TOKEN_TTL,
    }
    body = _token_b64(json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))
    signature = hmac.new(TOKEN_SIGNING_KEY.encode("utf-8"), body.encode("ascii"), hashlib.sha256).digest()
    return f"{body}.{_token_b64(signature)}"


def _decode_access_token(token: str) -> Dict[str, Any]:
    try:
        body, signature = token.split(".", 1)
    except ValueError:
        raise HTTPException(status_code=401, detail="无效的 Token")
    expected = _token_b64(hmac.new(TOKEN_SIGNING_KEY.encode("utf-8"), body.encode("ascii"), hashlib.sha256).digest())
    if not hmac.compare_digest(signature, expected):
        raise HTTPException(status_code=401, detail="无效的 Token")
    try:
        payload = json.loads(_token_unb64(body).decode("utf-8"))
    except Exception:
        raise HTTPException(status_code=401, detail="无效的 Token")
    if int(payload.get("exp") or 0) <= int(time.time()):
        raise HTTPException(status_code=401, detail="Token 已过期")
    return payload


def _touch_last_login(user_id: int):
    now = int(time.time())
    with AUTH_DB_LOCK:
        conn = _auth_conn()
        try:
            conn.execute("UPDATE users SET last_login_at = ?, updated_at = ? WHERE id = ?", (now, now, user_id))
            conn.commit()
        finally:
            conn.close()


@app.post("/login")
def login_endpoint(req: LoginRequest):
    username = (req.username or "").strip()
    password = req.password or ""
    if not username or not password:
        raise HTTPException(status_code=400, detail="账号或密码不能为空")
    user = _get_user_by_username(username)
    if not user or not _password_verify(password, user["password_hash"]):
        raise HTTPException(status_code=401, detail="账号或密码错误")
    if not user["is_active"]:
        raise HTTPException(status_code=403, detail="用户已被禁用")
    _touch_last_login(int(user["id"]))
    token = _issue_access_token(user)
    return {"code": 200, "token": token, "user": _public_user(user), "msg": "登录成功"}


def _load_current_user_from_token(token: str) -> Dict[str, Any]:
    payload = _decode_access_token(token)
    user = _get_user_by_id(int(payload.get("uid") or 0))
    if not user:
        raise HTTPException(status_code=401, detail="用户不存在")
    if not user["is_active"]:
        raise HTTPException(status_code=403, detail="用户已被禁用")
    if user["username"] != payload.get("usr") or user["role"] != payload.get("role"):
        raise HTTPException(status_code=401, detail="Token 已失效")
    return _public_user(user)


async def get_current_user(token: str = Depends(oauth2_scheme)):
    return _load_current_user_from_token(token)


@app.get("/auth/me")
def auth_me(current_user: Dict[str, Any] = Depends(get_current_user)):
    return current_user


async def verify_token(current_user: Dict[str, Any] = Depends(get_current_user)):
    return current_user


async def require_admin(current_user: Dict[str, Any] = Depends(get_current_user)):
    if current_user.get("role") != "admin":
        raise HTTPException(status_code=403, detail="需要管理员权限")
    return current_user


def _openapi_owner_scope(current_user: Dict[str, Any]) -> Optional[int]:
    if current_user.get("role") == "admin":
        return None
    return int(current_user["id"])


async def verify_token_flexible(
        token: Optional[str] = Query(None),
        authorization: Optional[str] = Header(None),
):
    bearer = None
    if authorization:
        parts = authorization.strip().split(None, 1)
        if len(parts) == 2 and parts[0].lower() == "bearer":
            bearer = parts[1].strip()
    final_token = token or bearer
    if not final_token:
        raise HTTPException(status_code=401, detail="缺少 Token")
    return _load_current_user_from_token(final_token)


def _extract_openapi_secret(authorization: Optional[str], x_api_key: Optional[str]) -> str:
    if x_api_key and x_api_key.strip():
        return x_api_key.strip()
    if authorization:
        parts = authorization.strip().split(None, 1)
        if len(parts) == 2 and parts[0].lower() == "bearer":
            return parts[1].strip()
    return ""


def require_openapi_key(module_code: str):
    async def dependency(
            request: Request,
            authorization: Optional[str] = Header(None),
            x_api_key: Optional[str] = Header(None),
    ):
        secret = _extract_openapi_secret(authorization, x_api_key)
        if not secret:
            raise HTTPException(status_code=401, detail="缺少 API Key")
        key_row = _get_openapi_key_by_secret(secret)
        if not key_row:
            raise HTTPException(status_code=401, detail="无效的 API Key")
        if str(key_row["client_status"] or "inactive") != "active":
            raise HTTPException(status_code=403, detail="调用方已被禁用")
        if str(key_row["status"] or "inactive") != "active":
            raise HTTPException(status_code=403, detail="API Key 已被禁用")
        expires_at = key_row["expires_at"]
        if expires_at is not None and int(expires_at) > 0 and int(expires_at) <= _now_ts():
            raise HTTPException(status_code=403, detail="API Key 已过期")
        if not _is_openapi_key_allowed_module(int(key_row["id"]), module_code):
            raise HTTPException(status_code=403, detail="当前 API Key 无权访问该模块")
        _touch_openapi_key_last_used(int(key_row["id"]))
        request.state.openapi_key_id = int(key_row["id"])
        request.state.openapi_client_id = int(key_row["client_id"])
        request.state.openapi_module_code = module_code
        request.state.openapi_key_name = str(key_row["name"] or "")
        request.state.openapi_client_name = str(key_row["client_name"] or "")
        return {
            "id": int(key_row["id"]),
            "client_id": int(key_row["client_id"]),
            "client_name": str(key_row["client_name"] or ""),
            "name": str(key_row["name"] or ""),
            "module_code": module_code,
        }
    return dependency


@app.middleware("http")
async def openapi_access_log_middleware(request: Request, call_next):
    if not request.url.path.startswith("/xembodied/v1"):
        return await call_next(request)
    started = time.time()
    response = None
    err_msg = ""
    try:
        response = await call_next(request)
        return response
    except Exception as e:
        err_msg = str(e)
        raise
    finally:
        try:
            _create_openapi_access_log(
                key_id=getattr(request.state, "openapi_key_id", None),
                client_id=getattr(request.state, "openapi_client_id", None),
                module_code=str(getattr(request.state, "openapi_module_code", "") or ""),
                path=request.url.path,
                method=request.method,
                status_code=int(getattr(response, "status_code", 500) or 500),
                latency_ms=int((time.time() - started) * 1000),
                ip=(request.client.host if request.client else ""),
                error_message=err_msg,
            )
        except Exception as log_err:
            logger.warning(f"[openapi] access log failed: {log_err}")


@app.get("/admin/users")
def admin_list_users(_: Dict[str, Any] = Depends(require_admin)):
    return {"items": _list_users()}


@app.post("/admin/users")
def admin_create_user(req: CreateUserRequest, _: Dict[str, Any] = Depends(require_admin)):
    username = _validate_username(req.username)
    password = _validate_password(req.password)
    role = (req.role or "user").strip().lower()
    if role not in {"admin", "user"}:
        raise HTTPException(status_code=400, detail="role 仅支持 admin 或 user")
    if _get_user_by_username(username):
        raise HTTPException(status_code=409, detail="用户名已存在")
    user_id = _create_user(username, password, role=role, is_active=req.is_active)
    user = _get_user_by_id(user_id)
    return {"ok": True, "user": _public_user(user)}


@app.put("/admin/users/{user_id}")
def admin_update_user(user_id: int, req: UpdateUserRequest, current_user: Dict[str, Any] = Depends(require_admin)):
    user = _get_user_by_id(user_id)
    if not user:
        raise HTTPException(status_code=404, detail="用户不存在")
    role = req.role.strip().lower() if req.role is not None else None
    password = _validate_password(req.password) if req.password is not None else None
    if role is not None and role not in {"admin", "user"}:
        raise HTTPException(status_code=400, detail="role 仅支持 admin 或 user")
    if user["id"] == current_user["id"] and req.is_active is False:
        raise HTTPException(status_code=400, detail="不能禁用当前登录管理员")
    if user["role"] == "admin" and bool(user["is_active"]):
        is_demoting = role == "user"
        is_disabling = req.is_active is False
        if (is_demoting or is_disabling) and _count_active_admins() <= 1:
            raise HTTPException(status_code=400, detail="至少需要保留一个启用中的管理员账号")
    _update_user(user_id, role=role, password=password, is_active=req.is_active)
    fresh = _get_user_by_id(user_id)
    return {"ok": True, "user": _public_user(fresh)}


@app.delete("/admin/users/{user_id}")
def admin_delete_user(user_id: int, current_user: Dict[str, Any] = Depends(require_admin)):
    user = _get_user_by_id(user_id)
    if not user:
        raise HTTPException(status_code=404, detail="用户不存在")
    if user["id"] == current_user["id"]:
        raise HTTPException(status_code=400, detail="不能删除当前登录管理员")
    if user["role"] == "admin" and bool(user["is_active"]) and _count_active_admins() <= 1:
        raise HTTPException(status_code=400, detail="至少需要保留一个启用中的管理员账号")
    _delete_user(user_id)
    return {"ok": True}


@app.get("/admin/api/routes/discovered")
def admin_discovered_routes(_: Dict[str, Any] = Depends(require_admin)):
    items = []
    for item in SYSTEM_API_MODULES:
        items.append({
            "code": item["code"],
            "name": item["name"],
            "category": item["category"],
            "method": item["method"],
            "path": item["path"],
            "description": item.get("description") or "",
            "auth_mode": item.get("auth_mode") or "token",
        })
    return {"items": items}


@app.post("/admin/api/modules/sync")
def admin_sync_api_modules(_: Dict[str, Any] = Depends(require_admin)):
    _seed_api_modules()
    return {"ok": True, "items": _list_api_modules()}


@app.get("/admin/api/modules")
def admin_list_api_modules(_: Dict[str, Any] = Depends(require_admin)):
    return {"items": _list_api_modules()}


@app.post("/admin/api/modules")
def admin_create_api_module(req: CreateApiModuleRequest, _: Dict[str, Any] = Depends(require_admin)):
    code = (req.code or "").strip()
    name = (req.name or "").strip()
    path = (req.path or "").strip()
    if not code or not name or not path:
        raise HTTPException(status_code=400, detail="code、name、path 不能为空")
    module_id = _create_api_module(
        {
            "code": code,
            "name": name,
            "category": (req.category or "other").strip() or "other",
            "method": (req.method or "GET").strip().upper() or "GET",
            "path": path,
            "description": (req.description or "").strip(),
            "auth_mode": (req.auth_mode or "token").strip() or "token",
            "is_enabled": req.is_enabled,
        },
        source="manual",
    )
    created = _get_api_module(module_id)
    return {"ok": True, "item": _public_api_module(created)}


@app.put("/admin/api/modules/{module_id}")
def admin_update_api_module(module_id: int, req: UpdateApiModuleRequest, _: Dict[str, Any] = Depends(require_admin)):
    module = _get_api_module(module_id)
    if not module:
        raise HTTPException(status_code=404, detail="API 模块不存在")
    payload: Dict[str, Any] = {}
    if req.code is not None:
        payload["code"] = req.code.strip()
    if req.name is not None:
        payload["name"] = req.name.strip()
    if req.category is not None:
        payload["category"] = req.category.strip() or "other"
    if req.method is not None:
        payload["method"] = req.method.strip().upper() or "GET"
    if req.path is not None:
        payload["path"] = req.path.strip()
    if req.description is not None:
        payload["description"] = req.description.strip()
    if req.auth_mode is not None:
        payload["auth_mode"] = req.auth_mode.strip() or "token"
    if req.is_enabled is not None:
        payload["is_enabled"] = req.is_enabled
    _update_api_module(module_id, payload)
    fresh = _get_api_module(module_id)
    return {"ok": True, "item": _public_api_module(fresh)}


@app.delete("/admin/api/modules/{module_id}")
def admin_delete_api_module(module_id: int, _: Dict[str, Any] = Depends(require_admin)):
    module = _get_api_module(module_id)
    if not module:
        raise HTTPException(status_code=404, detail="API 模块不存在")
    _delete_api_module(module_id)
    return {"ok": True}


@app.get("/admin/api/keys")
def admin_list_api_keys(_: Dict[str, Any] = Depends(require_admin)):
    return {"items": _list_api_keys()}


@app.post("/admin/api/keys")
def admin_create_api_key(req: CreateApiKeyRequest, _: Dict[str, Any] = Depends(require_admin)):
    name = (req.name or "").strip()
    if not name:
        raise HTTPException(status_code=400, detail="密钥名称不能为空")
    key_id = _create_api_key(
        name=name,
        description=(req.description or "").strip(),
        allowed_modules=req.allowed_modules or [],
        is_active=req.is_active,
        expires_at=req.expires_at,
    )
    created = _get_api_key(key_id)
    return {"ok": True, "item": _public_api_key(created)}


@app.put("/admin/api/keys/{key_id}")
def admin_update_api_key(key_id: int, req: UpdateApiKeyRequest, _: Dict[str, Any] = Depends(require_admin)):
    api_key = _get_api_key(key_id)
    if not api_key:
        raise HTTPException(status_code=404, detail="API 密钥不存在")
    payload: Dict[str, Any] = {}
    if req.name is not None:
        payload["name"] = req.name.strip()
    if req.description is not None:
        payload["description"] = req.description.strip()
    if req.allowed_modules is not None:
        payload["allowed_modules"] = req.allowed_modules
    if req.is_active is not None:
        payload["is_active"] = req.is_active
    if req.expires_at is not None:
        payload["expires_at"] = req.expires_at
    _update_api_key(key_id, payload)
    fresh = _get_api_key(key_id)
    return {"ok": True, "item": _public_api_key(fresh)}


@app.delete("/admin/api/keys/{key_id}")
def admin_delete_api_key(key_id: int, _: Dict[str, Any] = Depends(require_admin)):
    api_key = _get_api_key(key_id)
    if not api_key:
        raise HTTPException(status_code=404, detail="API 密钥不存在")
    _delete_api_key(key_id)
    return {"ok": True}


@app.get("/admin/openapi/clients")
def admin_list_openapi_clients(current_user: Dict[str, Any] = Depends(verify_token)):
    return {"items": _list_openapi_clients(owner_user_id=_openapi_owner_scope(current_user))}


@app.post("/admin/openapi/clients")
def admin_create_openapi_client(req: CreateOpenApiClientRequest, current_user: Dict[str, Any] = Depends(verify_token)):
    name = (req.name or "").strip()
    if not name:
        raise HTTPException(status_code=400, detail="调用方名称不能为空")
    status = (req.status or "active").strip().lower()
    if status not in {"active", "inactive"}:
        raise HTTPException(status_code=400, detail="status 仅支持 active 或 inactive")
    client_id = _create_openapi_client(name, (req.remark or "").strip(), status, owner_user_id=int(current_user["id"]))
    row = _get_openapi_client(client_id)
    return {"ok": True, "item": _public_openapi_client(row)}


@app.put("/admin/openapi/clients/{client_id}")
def admin_update_openapi_client(client_id: int, req: UpdateOpenApiClientRequest, current_user: Dict[str, Any] = Depends(verify_token)):
    row = _get_openapi_client(client_id, owner_user_id=_openapi_owner_scope(current_user))
    if not row:
        raise HTTPException(status_code=404, detail="调用方不存在")
    payload: Dict[str, Any] = {}
    if req.name is not None:
        payload["name"] = req.name.strip()
    if req.remark is not None:
        payload["remark"] = req.remark.strip()
    if req.status is not None:
        payload["status"] = req.status.strip().lower()
        if payload["status"] not in {"active", "inactive"}:
            raise HTTPException(status_code=400, detail="status 仅支持 active 或 inactive")
    _update_openapi_client(client_id, payload)
    fresh = _get_openapi_client(client_id, owner_user_id=_openapi_owner_scope(current_user))
    return {"ok": True, "item": _public_openapi_client(fresh)}


@app.delete("/admin/openapi/clients/{client_id}")
def admin_delete_openapi_client(client_id: int, current_user: Dict[str, Any] = Depends(verify_token)):
    row = _get_openapi_client(client_id, owner_user_id=_openapi_owner_scope(current_user))
    if not row:
        raise HTTPException(status_code=404, detail="调用方不存在")
    _delete_openapi_client(client_id)
    return {"ok": True}


@app.get("/admin/openapi/modules")
def admin_list_openapi_modules(_: Dict[str, Any] = Depends(verify_token)):
    return {"items": _list_openapi_modules()}


@app.get("/admin/openapi/keys")
def admin_list_openapi_keys(current_user: Dict[str, Any] = Depends(verify_token)):
    return {"items": _list_openapi_keys(owner_user_id=_openapi_owner_scope(current_user))}


@app.post("/admin/openapi/keys")
def admin_create_openapi_key(req: CreateOpenApiKeyRequest, current_user: Dict[str, Any] = Depends(verify_token)):
    owner_scope = _openapi_owner_scope(current_user)
    if not _get_openapi_client(req.client_id, owner_user_id=owner_scope):
        raise HTTPException(status_code=404, detail="调用方不存在")
    name = (req.name or "").strip()
    if not name:
        raise HTTPException(status_code=400, detail="密钥名称不能为空")
    status = (req.status or "active").strip().lower()
    if status not in {"active", "inactive"}:
        raise HTTPException(status_code=400, detail="status 仅支持 active 或 inactive")
    key_id, plain_secret = _create_openapi_key(req.client_id, name, req.allowed_modules or [], status, req.expires_at)
    row = _get_openapi_key_row(key_id, owner_user_id=owner_scope)
    return {"ok": True, "item": _public_openapi_key(row, include_secret=True, plain_secret=plain_secret)}


@app.put("/admin/openapi/keys/{key_id}")
def admin_update_openapi_key(key_id: int, req: UpdateOpenApiKeyRequest, current_user: Dict[str, Any] = Depends(verify_token)):
    owner_scope = _openapi_owner_scope(current_user)
    row = _get_openapi_key_row(key_id, owner_user_id=owner_scope)
    if not row:
        raise HTTPException(status_code=404, detail="API Key 不存在")
    payload: Dict[str, Any] = {}
    if req.client_id is not None:
        if not _get_openapi_client(req.client_id, owner_user_id=owner_scope):
            raise HTTPException(status_code=404, detail="调用方不存在")
        payload["client_id"] = req.client_id
    if req.name is not None:
        payload["name"] = req.name.strip()
    if req.allowed_modules is not None:
        payload["allowed_modules"] = req.allowed_modules
    if req.status is not None:
        payload["status"] = req.status.strip().lower()
        if payload["status"] not in {"active", "inactive"}:
            raise HTTPException(status_code=400, detail="status 仅支持 active 或 inactive")
    if req.expires_at is not None:
        payload["expires_at"] = req.expires_at
    _update_openapi_key(key_id, payload)
    fresh = _get_openapi_key_row(key_id, owner_user_id=owner_scope)
    return {"ok": True, "item": _public_openapi_key(fresh)}


@app.delete("/admin/openapi/keys/{key_id}")
def admin_delete_openapi_key(key_id: int, current_user: Dict[str, Any] = Depends(verify_token)):
    row = _get_openapi_key_row(key_id, owner_user_id=_openapi_owner_scope(current_user))
    if not row:
        raise HTTPException(status_code=404, detail="API Key 不存在")
    _delete_openapi_key(key_id)
    return {"ok": True}


@app.get("/admin/openapi/logs")
def admin_list_openapi_logs(
        limit: int = Query(50, ge=1, le=200),
        offset: int = Query(0, ge=0),
        client_id: int = Query(0, ge=0),
        key_id: int = Query(0, ge=0),
        module_code: str = Query(""),
        status_code: int = Query(0, ge=0),
        _: Dict[str, Any] = Depends(require_admin),
):
    return _list_openapi_access_logs(limit=limit, offset=offset, client_id=client_id, key_id=key_id, module_code=(module_code or "").strip(), status_code=status_code)


_init_auth_db()
_ensure_seed_admin()
_seed_api_modules()
_seed_openapi_modules()



# 提供根路由，优先返回 static/index.html，其次回退到仓库根目录 web.html
@app.get("/")
def root_index():
    """返回前端页面。"""
    index_path = os.path.join(STATIC_DIR, "index.html")
    if os.path.exists(index_path):
        return FileResponse(index_path)
    if os.path.exists(DEFAULT_INDEX_HTML):
        return FileResponse(DEFAULT_INDEX_HTML)
    return Response(content="<h1>Welcome</h1><p>前端页面不存在，请检查部署。</p>", media_type="text/html")

def _proxy_join_url(base: str, path: str) -> str:
    return f"{base.rstrip('/')}" + "/" + path.lstrip("/")


def _proxy_headers() -> Dict[str, str]:
    return {"Accept": "application/json"}


def _guess_filename_from_url(url: str, fallback: str) -> str:
    try:
        path = unquote(urlparse(url).path or "")
        name = os.path.basename(path).strip()
        return name or fallback
    except Exception:
        return fallback


def _normalize_remote_url(url: str) -> str:
    if not url:
        return ""
    if url.startswith("http://") or url.startswith("https://"):
        return url
    return _proxy_join_url(HUNYUAN_WORLD_BASE, url)


def _candidate_remote_urls(meta: Any, task_id: str, key: str) -> List[str]:
    urls: List[str] = []
    if isinstance(meta, dict):
        for field in ["download_url", "url", "file_url", "path"]:
            value = (meta.get(field) or "").strip() if isinstance(meta.get(field), str) else meta.get(field)
            if value:
                urls.append(str(value))
    elif isinstance(meta, str) and meta.strip():
        urls.append(meta.strip())

    normalized = [u for u in urls if u]
    seen = set(normalized)

    # 兼容一些远端任务只给了逻辑 key，但真实可下载文件名是不同的情况。
    if task_kind := ("audio" if key in ["music", "background_music"] else None):
        pass
    alias_keys = []
    if key == "background_music":
        alias_keys = ["music", "audio", "music.wav", "background_music.wav", "background_music.mp3", "background_music.flac"]
    elif key == "music":
        alias_keys = ["background_music", "audio", "music.wav", "background_music.wav", "music.mp3", "background_music.mp3"]
    elif key == "metadata":
        alias_keys = ["metadata.json", "meta.json"]

    for alias in alias_keys:
        candidate = f"/download/{task_id}/{alias}"
        if candidate not in seen:
            normalized.append(candidate)
            seen.add(candidate)
    return normalized


def _safe_slug(value: str, fallback: str = "file") -> str:
    value = re.sub(r"[^0-9A-Za-z\u4e00-\u9fff._-]+", "_", (value or "").strip())
    value = value.strip("._-")
    return value or fallback


def _ensure_local_copy(remote_url: str, task_kind: str, task_id: str, key: str, preferred_name: str = "") -> Optional[Dict[str, Any]]:
    remote_url = _normalize_remote_url(remote_url)
    if not remote_url:
        return None

    base_dir = SPACE_DOWNLOAD_DIR if task_kind == "space" else AUDIO_DOWNLOAD_DIR if task_kind == "audio" else MODEL3D_DOWNLOAD_DIR
    task_dir = os.path.join(base_dir, task_id)
    os.makedirs(task_dir, exist_ok=True)

    fallback_name = f"{key}"
    source_name = _guess_filename_from_url(remote_url, fallback_name)
    ext = os.path.splitext(source_name)[1]
    if preferred_name:
        preferred_base = _safe_slug(preferred_name, key)
        filename = preferred_base + ext if ext else preferred_base
    else:
        filename = source_name
    local_path = os.path.join(task_dir, filename)

    if not os.path.exists(local_path) or os.path.getsize(local_path) <= 0:
        with requests.get(remote_url, stream=True, timeout=300) as resp:
            resp.raise_for_status()
            with open(local_path, "wb") as f:
                for chunk in resp.iter_content(1024 * 256):
                    if chunk:
                        f.write(chunk)

    media_type, _ = mimetypes.guess_type(local_path)
    return {
        "remote_url": remote_url,
        "local_path": local_path,
        "filename": os.path.basename(local_path),
        "download_url": f"/downloads/{task_kind}/{task_id}/{os.path.basename(local_path)}",
        "media_type": media_type or "application/octet-stream",
        "size": os.path.getsize(local_path),
    }


def _download_task_outputs(task: Dict[str, Any], task_kind: str) -> Dict[str, Any]:
    output_files = task.get("output_files") or {}
    local_files: Dict[str, Any] = {}
    scene_name = str(task.get("scene_name") or "").strip()
    preferred_audio_name = scene_name if scene_name else "music"

    for key, meta in output_files.items():
        candidates = _candidate_remote_urls(meta, task.get("task_id", "unknown"), key)
        info = None
        last_error = None
        preferred_name = preferred_audio_name if task_kind == "audio" and key in ["music", "background_music"] else ""
        for candidate in candidates:
            try:
                info = _ensure_local_copy(candidate, task_kind, task.get("task_id", "unknown"), key, preferred_name=preferred_name)
                if info:
                    break
            except Exception as e:
                last_error = e
        if info:
            local_files[key] = info
        else:
            if last_error:
                logger.warning(f"[proxy-download] task={task.get('task_id')} key={key} failed: {last_error}")
            local_files[key] = {"error": str(last_error) if last_error else "no downloadable url", "remote_candidates": candidates}

    # 音频任务兼容：background_music 视为主音频 music
    if task_kind == "audio":
        if "music" not in local_files and "background_music" in local_files and "error" not in (local_files.get("background_music") or {}):
            local_files["music"] = dict(local_files["background_music"])
        if "music" not in output_files and "background_music" in output_files:
            output_files["music"] = output_files["background_music"]

    task["output_files"] = output_files
    task["local_files"] = local_files
    task["auto_downloaded"] = bool(local_files) and all("error" not in (v or {}) for v in local_files.values())
    return task


def _fetch_remote_task(task_id: str) -> Dict[str, Any]:
    resp = requests.get(_proxy_join_url(HUNYUAN_WORLD_BASE, f"/tasks/{task_id}"), headers=_proxy_headers(), timeout=60)
    txt = resp.text or ""
    if not resp.ok:
        raise HTTPException(status_code=resp.status_code, detail=txt[:500] or f"查询远端任务失败: {resp.status_code}")
    try:
        return resp.json()
    except Exception:
        raise HTTPException(status_code=502, detail=f"远端任务状态不是合法 JSON: {txt[:300]}")


def _watch_and_download_task(task_id: str, task_kind: str):
    deadline = time.time() + DOWNLOAD_TIMEOUT_S
    while time.time() < deadline:
        try:
            task = _fetch_remote_task(task_id)
            status = str(task.get("status") or "").lower()
            if status == "completed":
                _download_task_outputs(task, task_kind)
                logger.info(f"[proxy-download] task={task_id} kind={task_kind} completed and downloaded")
                return
            if status == "failed":
                logger.warning(f"[proxy-download] task={task_id} kind={task_kind} failed before download")
                return
        except Exception as e:
            logger.warning(f"[proxy-download] poll task={task_id} failed: {e}")
        time.sleep(DOWNLOAD_POLL_INTERVAL_S)
    logger.warning(f"[proxy-download] task={task_id} kind={task_kind} timed out waiting for completion")


def _submit_json_proxy(endpoint: str, payload: Dict[str, Any], task_kind: str, background_tasks: BackgroundTasks) -> Dict[str, Any]:
    resp = requests.post(
        _proxy_join_url(HUNYUAN_WORLD_BASE, endpoint),
        headers={**_proxy_headers(), "Content-Type": "application/json"},
        data=json.dumps(payload, ensure_ascii=False),
        timeout=120,
    )
    txt = resp.text or ""
    if not resp.ok:
        raise HTTPException(status_code=resp.status_code, detail=txt[:500] or f"远端请求失败: {resp.status_code}")
    try:
        data = resp.json()
    except Exception:
        raise HTTPException(status_code=502, detail=f"远端返回不是合法 JSON: {txt[:300]}")
    task_id = data.get("task_id")
    if task_id:
        _PROXY_TASK_KIND[task_id] = task_kind
        background_tasks.add_task(_watch_and_download_task, task_id, task_kind)
        data["proxy_poll_url"] = f"/proxy/tasks/{task_id}"
    return data


def _submit_multipart_proxy(endpoint: str, files: Dict[str, Any], data: Dict[str, Any], task_kind: str, background_tasks: BackgroundTasks) -> Dict[str, Any]:
    resp = requests.post(
        _proxy_join_url(HUNYUAN_WORLD_BASE, endpoint),
        files=files,
        data=data,
        headers=_proxy_headers(),
        timeout=300,
    )
    txt = resp.text or ""
    if not resp.ok:
        raise HTTPException(status_code=resp.status_code, detail=txt[:500] or f"远端上传失败: {resp.status_code}")
    try:
        payload = resp.json()
    except Exception:
        raise HTTPException(status_code=502, detail=f"远端返回不是合法 JSON: {txt[:300]}")
    task_id = payload.get("task_id")
    if task_id:
        _PROXY_TASK_KIND[task_id] = task_kind
        background_tasks.add_task(_watch_and_download_task, task_id, task_kind)
        payload["proxy_poll_url"] = f"/proxy/tasks/{task_id}"
    return payload


def _base_dir_for_task_kind(task_kind: str) -> Optional[str]:
    if task_kind == "space":
        return SPACE_DOWNLOAD_DIR
    if task_kind == "audio":
        return AUDIO_DOWNLOAD_DIR
    if task_kind == "model3d":
        return MODEL3D_DOWNLOAD_DIR
    if task_kind == "song":
        return SONG_DOWNLOAD_DIR
    return None


def _local_download_info(task_kind: str, task_id: str, filename: str) -> Optional[Dict[str, Any]]:
    base_dir = _base_dir_for_task_kind(task_kind)
    if not base_dir:
        return None
    safe_name = os.path.basename(filename or "")
    if not safe_name:
        return None
    local_path = os.path.join(base_dir, task_id, safe_name)
    if not os.path.exists(local_path):
        return None
    media_type, _ = mimetypes.guess_type(local_path)
    return {
        "local_path": local_path,
        "filename": safe_name,
        "download_url": f"/downloads/{task_kind}/{task_id}/{safe_name}",
        "media_type": media_type or "application/octet-stream",
        "size": os.path.getsize(local_path),
    }


def _model3d_metadata_path(task_id: str) -> str:
    return os.path.join(MODEL3D_DOWNLOAD_DIR, task_id, "metadata.json")


def _build_model3d_task_payload(task_id: str, meta: Dict[str, Any]) -> Dict[str, Any]:
    meta = dict(meta or {})
    files = dict(meta.get("files") or {})
    if not files.get("model"):
        task_dir = os.path.join(MODEL3D_DOWNLOAD_DIR, task_id)
        if os.path.isdir(task_dir):
            for entry in os.listdir(task_dir):
                if entry.lower().endswith(".glb"):
                    files["model"] = entry
                    break
    if os.path.exists(_model3d_metadata_path(task_id)):
        files["metadata"] = "metadata.json"

    local_files: Dict[str, Any] = {}
    for key, filename in files.items():
        info = _local_download_info("model3d", task_id, filename)
        if info:
            local_files[key] = info

    output_files = {
        key: {
            "filename": value["filename"],
            "download_url": value["download_url"],
            "media_type": value["media_type"],
            "size": value["size"],
        }
        for key, value in local_files.items()
    }

    task = {
        "task_id": task_id,
        "task_kind": "model3d",
        "status": meta.get("status") or ("completed" if "model" in local_files else "missing"),
        "progress": meta.get("progress", 100 if "model" in local_files else 0),
        "message": meta.get("message") or ("model ready" if "model" in local_files else "model file missing"),
        "model_name": meta.get("model_name") or task_id,
        "scene_name": meta.get("model_name") or task_id,
        "quality": meta.get("quality") or "custom",
        "note": meta.get("note") or "",
        "created_at": meta.get("created_at") or "",
        "updated_at": meta.get("updated_at") or "",
        "request": meta.get("request") or {},
        "source_image": meta.get("source_image") or {},
        "files": files,
        "output_files": output_files,
        "local_files": local_files,
        "auto_downloaded": "model" in local_files,
        "filename": (local_files.get("model") or {}).get("filename", ""),
    }
    return task


def _load_model3d_task(task_id: str) -> Dict[str, Any]:
    task_dir = os.path.join(MODEL3D_DOWNLOAD_DIR, task_id)
    if not os.path.isdir(task_dir):
        raise HTTPException(status_code=404, detail="3D model task not found")

    metadata_path = _model3d_metadata_path(task_id)
    meta: Dict[str, Any] = {}
    if os.path.exists(metadata_path):
        try:
            with open(metadata_path, "r", encoding="utf-8") as f:
                meta = json.load(f)
        except Exception as e:
            logger.warning(f"[model3d] failed to load metadata for {task_id}: {e}")
            meta = {}
    return _build_model3d_task_payload(task_id, meta)


def _list_model3d_tasks() -> List[Dict[str, Any]]:
    items: List[Dict[str, Any]] = []
    if not os.path.isdir(MODEL3D_DOWNLOAD_DIR):
        return items

    for entry in os.scandir(MODEL3D_DOWNLOAD_DIR):
        if not entry.is_dir():
            continue
        try:
            task = _load_model3d_task(entry.name)
            task["_sort_ts"] = entry.stat().st_mtime
            items.append(task)
        except Exception as e:
            logger.warning(f"[model3d] skip task {entry.name}: {e}")
    items.sort(key=lambda x: x.get("_sort_ts", 0), reverse=True)
    for item in items:
        item.pop("_sort_ts", None)
    return items


# ================== ComfyUI 歌曲生成（HeartMuLa） ==================
_COMFYUI_SONG_TEMPLATE_LOCK = threading.RLock()
_COMFYUI_SONG_TEMPLATE: Optional[Dict[str, Any]] = None
_COMFYUI_SONG_TEMPLATE_MTIME: float = 0.0


def _read_json_maybe(path: str) -> Optional[Dict[str, Any]]:
    if not path or not os.path.exists(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as f:
            obj = json.load(f)
        return obj if isinstance(obj, dict) else None
    except Exception:
        return None


def _write_json(path: str, data: Dict[str, Any]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def _song_task_dir(task_id: str) -> str:
    return os.path.join(SONG_DOWNLOAD_DIR, task_id)


def _song_meta_path(task_id: str) -> str:
    return os.path.join(_song_task_dir(task_id), "metadata.json")


def _load_song_meta(task_id: str) -> Dict[str, Any]:
    meta = _read_json_maybe(_song_meta_path(task_id))
    if not meta:
        raise HTTPException(status_code=404, detail="song task not found")
    return meta


def _save_song_meta(task_id: str, meta: Dict[str, Any]) -> None:
    _write_json(_song_meta_path(task_id), meta)


def _find_prompt_node_id(prompt: Dict[str, Any], class_type: str) -> Optional[str]:
    for nid, node in (prompt or {}).items():
        if isinstance(node, dict) and node.get("class_type") == class_type:
            return str(nid)
    return None


def _load_comfyui_song_template() -> Dict[str, Any]:
    """
    读取 ComfyUI 工作流模板（prompt 格式），并返回深拷贝，避免被调用方修改缓存。
    """
    global _COMFYUI_SONG_TEMPLATE, _COMFYUI_SONG_TEMPLATE_MTIME
    path = (COMFYUI_SONG_WORKFLOW_PATH or "").strip()
    if not path:
        raise RuntimeError("COMFYUI_SONG_WORKFLOW_PATH is empty")
    if not os.path.exists(path):
        raise RuntimeError(f"ComfyUI workflow not found: {path}")

    mtime = 0.0
    try:
        mtime = os.path.getmtime(path)
    except Exception:
        mtime = 0.0

    with _COMFYUI_SONG_TEMPLATE_LOCK:
        if _COMFYUI_SONG_TEMPLATE is not None and _COMFYUI_SONG_TEMPLATE_MTIME == mtime:
            return copy.deepcopy(_COMFYUI_SONG_TEMPLATE)

        with open(path, "r", encoding="utf-8") as f:
            obj = json.load(f)
        if not isinstance(obj, dict):
            raise RuntimeError("ComfyUI workflow template must be a JSON object")
        _COMFYUI_SONG_TEMPLATE = obj
        _COMFYUI_SONG_TEMPLATE_MTIME = mtime
        return copy.deepcopy(_COMFYUI_SONG_TEMPLATE)


def _comfyui_url(path: str) -> str:
    return _proxy_join_url(COMFYUI_BASE, path)


def _comfyui_get_history(prompt_id: str) -> Dict[str, Any]:
    if not prompt_id:
        raise RuntimeError("prompt_id is empty")
    url = _comfyui_url(f"/history/{prompt_id}")
    try:
        resp = requests.get(url, timeout=60)
    except requests.RequestException as e:
        raise HTTPException(status_code=502, detail=f"Cannot reach ComfyUI: {e}")
    txt = resp.text or ""
    if not resp.ok:
        raise HTTPException(status_code=resp.status_code, detail=txt[:500] or f"ComfyUI history error: {resp.status_code}")
    try:
        data = resp.json()
    except Exception:
        raise HTTPException(status_code=502, detail=f"ComfyUI history is not JSON: {txt[:300]}")

    if isinstance(data, dict) and prompt_id in data and isinstance(data.get(prompt_id), dict):
        return data[prompt_id]
    return data if isinstance(data, dict) else {"raw": data}


def _comfyui_find_audio_files(obj: Any) -> List[Dict[str, str]]:
    """
    从 ComfyUI history 对象里尽可能解析音频文件信息：
    {"filename": "...", "subfolder": "...", "type": "output"}。
    """
    exts = (".wav", ".mp3", ".flac", ".ogg", ".m4a", ".aac")
    found: List[Dict[str, str]] = []

    def walk(x: Any):
        if isinstance(x, dict):
            fn = x.get("filename")
            if isinstance(fn, str) and fn.lower().endswith(exts):
                found.append({
                    "filename": fn,
                    "subfolder": str(x.get("subfolder") or ""),
                    "type": str(x.get("type") or "output"),
                })
            for v in x.values():
                walk(v)
        elif isinstance(x, list):
            for it in x:
                walk(it)

    walk(obj)
    # dedupe
    uniq: List[Dict[str, str]] = []
    seen = set()
    for it in found:
        key = (it.get("filename", ""), it.get("subfolder", ""), it.get("type", ""))
        if key in seen:
            continue
        seen.add(key)
        uniq.append(it)
    return uniq


def _comfyui_download_file(file_desc: Dict[str, str], out_path: str, req_id: str = "") -> str:
    filename = (file_desc.get("filename") or "").strip()
    subfolder = (file_desc.get("subfolder") or "").strip()
    ftype = (file_desc.get("type") or "output").strip() or "output"
    if not filename:
        raise RuntimeError("empty filename in ComfyUI output")

    params = {"filename": filename, "subfolder": subfolder, "type": ftype}
    view_paths = ["/view", "/api/view"]
    last_error: Optional[str] = None
    for view_path in view_paths:
        url = _comfyui_url(view_path)
        try:
            resp = requests.get(url, params=params, timeout=COMFYUI_TIMEOUT_S, stream=True)
        except requests.RequestException as e:
            last_error = str(e)
            continue
        try:
            if resp.status_code != 200:
                last_error = resp.text[:200]
                continue
            os.makedirs(os.path.dirname(out_path), exist_ok=True)
            with open(out_path, "wb") as f:
                for chunk in resp.iter_content(1024 * 256):
                    if chunk:
                        f.write(chunk)
            logger.info(f"[song][{req_id}] downloaded -> {out_path}")
            return out_path
        finally:
            try:
                resp.close()
            except Exception:
                pass
    raise RuntimeError(f"download audio from ComfyUI failed: {last_error or 'unknown'}")


def _build_song_task_payload(task_id: str, meta: Dict[str, Any]) -> Dict[str, Any]:
    meta = dict(meta or {})
    files = dict(meta.get("files") or {})
    if os.path.exists(_song_meta_path(task_id)):
        files.setdefault("metadata", "metadata.json")

    local_files: Dict[str, Any] = {}
    for key, filename in files.items():
        info = _local_download_info("song", task_id, filename)
        if info:
            local_files[key] = info

    output_files = {
        key: {
            "filename": value["filename"],
            "download_url": value["download_url"],
            "media_type": value["media_type"],
            "size": value["size"],
        }
        for key, value in local_files.items()
    }

    status = str(meta.get("status") or "queued").lower()
    progress = int(meta.get("progress", 0 if status in ("queued", "pending") else 50 if status in ("running",) else 100 if status == "completed" else 0))
    message = str(meta.get("message") or "")
    song_name = str(meta.get("song_name") or meta.get("scene_name") or task_id).strip() or task_id
    tags = str(meta.get("tags") or (meta.get("request") or {}).get("tags") or "").strip()
    lyrics = str(meta.get("lyrics") or (meta.get("request") or {}).get("lyrics") or "").strip()

    comfyui_info = dict(meta.get("comfyui") or {})
    prompt_id = str(comfyui_info.get("prompt_id") or meta.get("prompt_id") or "").strip()

    return {
        "task_id": task_id,
        "task_kind": "song",
        "status": status,
        "progress": progress,
        "message": message,
        "scene_name": song_name,
        "song_name": song_name,
        "tags": tags,
        "lyrics": lyrics,
        "created_at": meta.get("created_at") or "",
        "updated_at": meta.get("updated_at") or "",
        "request": meta.get("request") or {},
        "comfyui": {**comfyui_info, "prompt_id": prompt_id} if prompt_id or comfyui_info else {},
        "files": files,
        "output_files": output_files,
        "local_files": local_files,
        "auto_downloaded": bool(local_files.get("song") or local_files.get("audio")),
        "proxy_poll_url": f"/proxy/songs/{task_id}",
        "filename": (local_files.get("song") or local_files.get("audio") or {}).get("filename", ""),
    }


def _load_song_task(task_id: str) -> Dict[str, Any]:
    meta = _load_song_meta(task_id)
    return _build_song_task_payload(task_id, meta)


def _list_song_tasks() -> List[Dict[str, Any]]:
    items: List[Dict[str, Any]] = []
    if not os.path.isdir(SONG_DOWNLOAD_DIR):
        return items
    for entry in os.scandir(SONG_DOWNLOAD_DIR):
        if not entry.is_dir():
            continue
        try:
            task = _load_song_task(entry.name)
            task["_sort_ts"] = entry.stat().st_mtime
            items.append(task)
        except Exception as e:
            logger.warning(f"[song] skip task {entry.name}: {e}")
    items.sort(key=lambda x: x.get("_sort_ts", 0), reverse=True)
    for item in items:
        item.pop("_sort_ts", None)
    return items


def _refresh_song_task(task_id: str, allow_download: bool = True) -> Dict[str, Any]:
    meta = _load_song_meta(task_id)
    status = str(meta.get("status") or "queued").lower()

    # 已经完成且文件存在，则直接返回
    existing = meta.get("files") or {}
    audio_name = existing.get("song") or existing.get("audio") or ""
    if status == "completed" and audio_name and os.path.exists(os.path.join(_song_task_dir(task_id), os.path.basename(audio_name))):
        return _build_song_task_payload(task_id, meta)

    prompt_id = str((meta.get("comfyui") or {}).get("prompt_id") or meta.get("prompt_id") or "").strip()
    if not prompt_id:
        return _build_song_task_payload(task_id, meta)

    try:
        hist = _comfyui_get_history(prompt_id)
    except Exception as e:
        meta["status"] = status if status in ("queued", "running") else "queued"
        meta["progress"] = int(meta.get("progress") or 0)
        meta["message"] = f"comfyui unreachable: {e}"
        meta["updated_at"] = time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime())
        _save_song_meta(task_id, meta)
        return _build_song_task_payload(task_id, meta)

    outputs = hist.get("outputs") if isinstance(hist, dict) else None
    status_obj = hist.get("status") if isinstance(hist, dict) else None
    status_str = ""
    if isinstance(status_obj, dict):
        status_str = str(status_obj.get("status_str") or status_obj.get("status") or "").lower()

    audio_files = _comfyui_find_audio_files(outputs or hist)
    now_iso = time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime())

    if status_str in ("error", "failed"):
        meta["status"] = "failed"
        meta["progress"] = 100
        meta["message"] = "comfyui failed"
        meta["updated_at"] = now_iso
        _save_song_meta(task_id, meta)
        return _build_song_task_payload(task_id, meta)

    if not audio_files:
        meta["status"] = "running"
        meta["progress"] = max(int(meta.get("progress") or 0), 30)
        meta["message"] = "running"
        meta["updated_at"] = now_iso
        _save_song_meta(task_id, meta)
        return _build_song_task_payload(task_id, meta)

    # 有输出文件
    meta.setdefault("output_files", {})
    meta["output_files"]["song"] = audio_files[0]

    if allow_download:
        filename = os.path.basename(audio_files[0].get("filename") or f"{task_id}.flac")
        local_path = os.path.join(_song_task_dir(task_id), filename)
        try:
            _comfyui_download_file(audio_files[0], local_path, req_id=task_id[:8])
            meta.setdefault("files", {})
            meta["files"]["song"] = filename
            meta["status"] = "completed"
            meta["progress"] = 100
            meta["message"] = "song ready"
            meta["updated_at"] = now_iso
            _save_song_meta(task_id, meta)
        except Exception as e:
            meta["status"] = "running"
            meta["progress"] = max(int(meta.get("progress") or 0), 50)
            meta["message"] = f"download pending: {e}"
            meta["updated_at"] = now_iso
            _save_song_meta(task_id, meta)

    return _build_song_task_payload(task_id, meta)


def _watch_and_download_song(task_id: str):
    deadline = time.time() + DOWNLOAD_TIMEOUT_S
    while time.time() < deadline:
        try:
            task = _refresh_song_task(task_id, allow_download=True)
            status = str(task.get("status") or "").lower()
            if status in ("completed", "failed"):
                return
        except Exception as e:
            logger.warning(f"[song] poll task={task_id} failed: {e}")
        time.sleep(DOWNLOAD_POLL_INTERVAL_S)
    logger.warning(f"[song] task={task_id} timed out waiting for completion")


@app.post("/proxy/generate_3d_model")
def proxy_generate_3d_model(body: Dict[str, Any] = Body(...), _: str = Depends(verify_token)):
    image_base64 = str(body.get("image") or "").strip()
    if not image_base64:
        raise HTTPException(status_code=400, detail="image is required")

    task_id = str(uuid.uuid4())
    model_name = _safe_slug(str(body.get("model_name") or "").strip(), "model3d")
    quality = str(body.get("quality") or "high").strip() or "high"
    note = str(body.get("note") or "").strip()

    remote_payload: Dict[str, Any] = {"image": image_base64}
    for key in ["num_inference_steps", "guidance_scale", "octree_resolution", "seed", "texture"]:
        if key in body and body.get(key) is not None:
            remote_payload[key] = body.get(key)

    try:
        resp = requests.post(
            _proxy_join_url(MODEL3D_BASE, "/generate"),
            headers={"Content-Type": "application/json", "Accept": "application/octet-stream, model/gltf-binary, application/json"},
            data=json.dumps(remote_payload, ensure_ascii=False),
            timeout=600,
        )
    except requests.RequestException as e:
        raise HTTPException(status_code=502, detail=f"3D model service request failed: {e}")

    if not resp.ok:
        detail = resp.text or f"HTTP {resp.status_code}"
        try:
            detail_json = resp.json()
            detail = detail_json.get("detail") or detail_json.get("message") or detail
        except Exception:
            pass
        raise HTTPException(status_code=resp.status_code, detail=detail[:500])

    content_type = (resp.headers.get("Content-Type") or "").lower()
    if "application/json" in content_type:
        try:
            payload = resp.json()
        except Exception:
            payload = {"detail": resp.text[:500]}
        raise HTTPException(status_code=502, detail=payload.get("detail") or payload.get("message") or "unexpected JSON response from 3D model service")

    task_dir = os.path.join(MODEL3D_DOWNLOAD_DIR, task_id)
    os.makedirs(task_dir, exist_ok=True)

    model_filename = f"{model_name}.glb"
    model_path = os.path.join(task_dir, model_filename)
    with open(model_path, "wb") as f:
        f.write(resp.content)

    now_iso = time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime())
    metadata = {
        "task_id": task_id,
        "task_kind": "model3d",
        "status": "completed",
        "progress": 100,
        "message": "model ready",
        "model_name": model_name,
        "quality": quality,
        "note": note,
        "created_at": now_iso,
        "updated_at": now_iso,
        "request": {
            "quality": quality,
            "num_inference_steps": remote_payload.get("num_inference_steps"),
            "guidance_scale": remote_payload.get("guidance_scale"),
            "octree_resolution": remote_payload.get("octree_resolution"),
            "seed": remote_payload.get("seed"),
            "texture": remote_payload.get("texture"),
            "image_length": len(image_base64),
        },
        "source_image": {
            "filename": str(body.get("image_name") or "").strip(),
            "mime_type": str(body.get("image_type") or "").strip(),
        },
        "files": {
            "model": model_filename,
            "metadata": "metadata.json",
        },
    }
    with open(_model3d_metadata_path(task_id), "w", encoding="utf-8") as f:
        json.dump(metadata, f, ensure_ascii=False, indent=2)

    return _load_model3d_task(task_id)

 
@app.post("/proxy/emotion/analyze")
async def proxy_emotion_analyze(file: UploadFile = File(...), _: Dict[str, Any] = Depends(verify_token)):
    filename = (file.filename or "upload.mp4").strip() or "upload.mp4"
    content_type = (file.content_type or "").strip()
    if content_type and not content_type.startswith("video/"):
        raise HTTPException(status_code=400, detail="请上传视频文件")

    file_bytes = await file.read()
    if not file_bytes:
        raise HTTPException(status_code=400, detail="上传文件不能为空")

    try:
        resp = requests.post(
            _proxy_join_url(EMOTION_SERVICE_BASE, "/api/analyze"),
            files={"file": (filename, io.BytesIO(file_bytes), content_type or "application/octet-stream")},
            timeout=1800,
        )
    except requests.RequestException as e:
        raise HTTPException(status_code=502, detail=f"Emotion service request failed: {e}")

    text = resp.text or ""
    try:
        data = resp.json() if text else {}
    except Exception:
        data = {"raw": text}

    if not resp.ok:
        detail = data.get("detail") or data.get("message") or data.get("raw") or f"HTTP {resp.status_code}"
        raise HTTPException(status_code=resp.status_code if resp.status_code < 500 else 502, detail=str(detail)[:500])

    return data


@app.get("/proxy/models")
def proxy_list_models(limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0), _: str = Depends(verify_token)):
    items = _list_model3d_tasks()
    sliced = items[offset: offset + limit]
    summaries = [
        {
            "task_id": item.get("task_id"),
            "model_name": item.get("model_name"),
            "filename": item.get("filename"),
            "quality": item.get("quality"),
            "status": item.get("status"),
            "created_at": item.get("created_at"),
            "updated_at": item.get("updated_at"),
        }
        for item in sliced
    ]
    return {"items": summaries, "total": len(items), "limit": limit, "offset": offset}


@app.get("/proxy/models/{task_id}")
def proxy_model_detail(task_id: str, _: str = Depends(verify_token)):
    return _load_model3d_task(task_id)


@app.post("/proxy/generate_song")
def proxy_generate_song(
        body: Dict[str, Any] = Body(...),
        background_tasks: BackgroundTasks = None,
        _: str = Depends(verify_token),
):
    tags = str(body.get("tags") or "").strip()
    lyrics = str(body.get("lyrics") or "").strip()
    song_name = str(body.get("song_name") or body.get("scene_name") or "").strip()
    if not tags:
        raise HTTPException(status_code=400, detail="tags is required")
    if not lyrics:
        raise HTTPException(status_code=400, detail="lyrics is required")

    # 本地任务 ID（用于历史与下载路径）；ComfyUI 会返回自己的 prompt_id
    task_id = uuid.uuid4().hex

    # 使用工作流模板构建 prompt
    prompt = _load_comfyui_song_template()
    gen_id = _find_prompt_node_id(prompt, "HeartMuLaMusicGenerator")
    if not gen_id:
        raise HTTPException(status_code=500, detail="workflow missing HeartMuLaMusicGenerator node")

    # 可选参数覆盖
    duration_seconds = body.get("duration_seconds")
    if duration_seconds is None:
        duration_seconds = body.get("duration")  # 兼容前端可能用 duration
    try:
        duration_seconds_i = int(duration_seconds) if duration_seconds is not None else int(prompt[gen_id]["inputs"].get("duration_seconds") or 150)
    except Exception:
        duration_seconds_i = 150
    duration_seconds_i = max(10, min(600, duration_seconds_i))

    seed = body.get("seed")
    try:
        seed_i = int(seed) if seed is not None else int(secrets.randbelow(2**31))
    except Exception:
        seed_i = int(secrets.randbelow(2**31))

    prompt[gen_id].setdefault("inputs", {})
    prompt[gen_id]["inputs"]["lyrics"] = lyrics
    prompt[gen_id]["inputs"]["tags"] = tags
    prompt[gen_id]["inputs"]["duration_seconds"] = duration_seconds_i
    prompt[gen_id]["inputs"]["seed"] = seed_i
    # 允许外部覆盖温度等参数
    for key in ["temperature", "top_k", "cfg_scale"]:
        if key in body and body.get(key) is not None:
            prompt[gen_id]["inputs"][key] = body.get(key)

    save_id = _find_prompt_node_id(prompt, "SaveAudio")
    if save_id:
        prompt[save_id].setdefault("inputs", {})
        # 让 ComfyUI 输出放到 output/song/<task_id>_*.flac，便于定位
        prompt[save_id]["inputs"]["filename_prefix"] = f"song/{task_id}"

    payload = {"prompt": prompt, "client_id": uuid.uuid4().hex}
    url = _comfyui_url("/prompt")
    try:
        resp = requests.post(url, json=payload, timeout=60)
    except requests.RequestException as e:
        raise HTTPException(status_code=502, detail=f"Cannot reach ComfyUI: {e}")
    txt = resp.text or ""
    if not resp.ok:
        raise HTTPException(status_code=resp.status_code, detail=txt[:500] or f"ComfyUI error: {resp.status_code}")
    try:
        js = resp.json()
    except Exception:
        raise HTTPException(status_code=502, detail=f"ComfyUI response is not JSON: {txt[:300]}")

    prompt_id = str(js.get("prompt_id") or "").strip()
    number = js.get("number")
    if not prompt_id:
        raise HTTPException(status_code=502, detail=f"ComfyUI missing prompt_id: {js}")

    os.makedirs(_song_task_dir(task_id), exist_ok=True)
    now_iso = time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime())
    meta = {
        "task_id": task_id,
        "task_kind": "song",
        "status": "queued",
        "progress": 0,
        "message": "queued",
        "song_name": song_name or task_id,
        "tags": tags,
        "lyrics": lyrics,
        "created_at": now_iso,
        "updated_at": now_iso,
        "request": {
            "tags": tags,
            "lyrics": lyrics,
            "song_name": song_name or "",
            "duration_seconds": duration_seconds_i,
            "seed": seed_i,
            "temperature": prompt[gen_id]["inputs"].get("temperature"),
            "top_k": prompt[gen_id]["inputs"].get("top_k"),
            "cfg_scale": prompt[gen_id]["inputs"].get("cfg_scale"),
        },
        "comfyui": {
            "base": COMFYUI_BASE,
            "prompt_id": prompt_id,
            "number": number,
        },
        "files": {
            "metadata": "metadata.json",
        },
    }
    _save_song_meta(task_id, meta)

    # 后台拉取输出，避免前端必须一直轮询才会下载
    if background_tasks is not None:
        background_tasks.add_task(_watch_and_download_song, task_id)

    return _load_song_task(task_id)


@app.get("/proxy/songs")
def proxy_list_songs(limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0), _: str = Depends(verify_token)):
    items = _list_song_tasks()
    sliced = items[offset: offset + limit]
    return {"items": sliced, "total": len(items), "limit": limit, "offset": offset}


@app.get("/proxy/songs/{task_id}")
def proxy_song_detail(task_id: str, _: str = Depends(verify_token)):
    return _refresh_song_task(task_id, allow_download=True)


def _openapi_job_parts(job_id: str) -> Tuple[str, str]:
    prefix, sep, raw_id = str(job_id or "").partition(":")
    if not sep or not prefix or not raw_id:
        raise HTTPException(status_code=400, detail="非法 job_id")
    return prefix, raw_id


def _openapi_song_payload(task: Dict[str, Any]) -> Dict[str, Any]:
    task_id = str(task.get("task_id") or "")
    files = task.get("local_files") or task.get("output_files") or {}
    transformed_files: Dict[str, Any] = {}
    for key, info in files.items():
        if not isinstance(info, dict):
            continue
        filename = str(info.get("filename") or "")
        transformed_files[key] = {
            "filename": filename,
            "download_url": f"/xembodied/v1/files/song/{task_id}/{filename}" if filename else "",
            "media_type": info.get("media_type") or "",
            "size": info.get("size") or 0,
        }
    return {
        "job_id": f"song:{task_id}",
        "task_id": task_id,
        "job_type": "song",
        "status": task.get("status"),
        "progress": task.get("progress"),
        "message": task.get("message"),
        "created_at": task.get("created_at"),
        "updated_at": task.get("updated_at"),
        "song_name": task.get("song_name"),
        "result": {
            "files": transformed_files,
            "poll_url": f"/xembodied/v1/jobs/song:{task_id}",
            "result_url": f"/xembodied/v1/jobs/song:{task_id}/result",
        },
    }


@app.post("/xembodied/v1/tts")
def openapi_tts(req: OpenApiTtsRequest, _: Dict[str, Any] = Depends(require_openapi_key("tts"))):
    spk_id = (req.spk_id or "").strip()
    text = (req.text or "").strip()
    if not spk_id or not text:
        raise HTTPException(status_code=400, detail="spk_id 和 text 不能为空")
    prompt_bytes, prompt_text, _ = _get_ref_cached(spk_id)
    resp = None
    try:
        resp = _cosyvoice_post(io.BytesIO(prompt_bytes), text, prompt_text, stream=True)
        if resp.status_code != 200:
            raise HTTPException(status_code=502, detail=resp.text[:500] or "TTS service error")
        pcm = b"".join(resp.iter_content(1024))
        pcm_np = np.frombuffer(pcm, dtype=np.int16)
        wav_buf = io.BytesIO()
        sf.write(wav_buf, pcm_np, samplerate=COSYVOICE_OUT_SR, format="WAV", subtype="PCM_16")
        audio_b64 = base64.b64encode(wav_buf.getvalue()).decode("ascii")
        return {
            "ok": True,
            "module": "tts",
            "spk_id": spk_id,
            "sample_rate": COSYVOICE_OUT_SR,
            "audio_format": "wav",
            "audio_base64": audio_b64,
        }
    finally:
        try:
            resp.close()
        except Exception:
            pass


@app.post("/xembodied/v1/chat")
def openapi_chat(req: OpenApiChatRequest, api_key: Dict[str, Any] = Depends(require_openapi_key("chat"))):
    message = (req.message or "").strip()
    if not message:
        raise HTTPException(status_code=400, detail="message 不能为空")
    data = _dify_call_blocking(
        message=message,
        system_prompt=req.system_prompt or "",
        conversation_id=req.conversation_id,
        user_id=(req.user_id or f"openapi-client-{api_key['client_id']}").strip(),
    )
    return {
        "ok": True,
        "module": "chat",
        "answer": data.get("answer") or data.get("output") or "",
        "conversation_id": data.get("conversation_id") or req.conversation_id,
        "raw": data,
    }


@app.post("/xembodied/v1/song/jobs")
def openapi_create_song_job(
        req: OpenApiSongJobRequest,
        background_tasks: BackgroundTasks,
        _: Dict[str, Any] = Depends(require_openapi_key("song_jobs")),
):
    task = proxy_generate_song(
        body=req.dict(exclude_none=True),
        background_tasks=background_tasks,
        _=None,
    )
    return _openapi_song_payload(task)


@app.get("/xembodied/v1/jobs/{job_id}")
def openapi_job_status(job_id: str, _: Dict[str, Any] = Depends(require_openapi_key("jobs_read"))):
    job_type, raw_id = _openapi_job_parts(job_id)
    if job_type == "song":
        return _openapi_song_payload(_refresh_song_task(raw_id, allow_download=True))
    raise HTTPException(status_code=404, detail="暂不支持的 job 类型")


@app.get("/xembodied/v1/jobs/{job_id}/result")
def openapi_job_result(job_id: str, _: Dict[str, Any] = Depends(require_openapi_key("jobs_read"))):
    job_type, raw_id = _openapi_job_parts(job_id)
    if job_type == "song":
        task = _refresh_song_task(raw_id, allow_download=True)
        if str(task.get("status") or "").lower() != "completed":
            raise HTTPException(status_code=409, detail="任务尚未完成")
        return _openapi_song_payload(task)
    raise HTTPException(status_code=404, detail="暂不支持的 job 类型")


@app.get("/xembodied/v1/files/{task_kind}/{task_id}/{filename}")
def openapi_download_file(task_kind: str, task_id: str, filename: str, _: Dict[str, Any] = Depends(require_openapi_key("jobs_read"))):
    base_dir = {
        "song": SONG_DOWNLOAD_DIR,
    }.get(task_kind)
    if not base_dir:
        raise HTTPException(status_code=404, detail="未知文件类型")
    safe_name = os.path.basename(filename)
    file_path = os.path.abspath(os.path.join(base_dir, task_id, safe_name))
    task_root = os.path.abspath(os.path.join(base_dir, task_id))
    if not file_path.startswith(task_root):
        raise HTTPException(status_code=400, detail="非法文件路径")
    if not os.path.exists(file_path):
        raise HTTPException(status_code=404, detail="文件不存在")
    media_type, _guess = mimetypes.guess_type(file_path)
    return FileResponse(file_path, media_type=media_type or "application/octet-stream", filename=safe_name)


@app.post("/proxy/generate_space_only")
def proxy_generate_space_only(body: Dict[str, Any] = Body(...), background_tasks: BackgroundTasks = None, _: str = Depends(verify_token)):
    return _submit_json_proxy("/generate_space_only", body, "space", background_tasks)


@app.post("/proxy/generate_music_only")
def proxy_generate_music_only(body: Dict[str, Any] = Body(...), background_tasks: BackgroundTasks = None, _: str = Depends(verify_token)):
    return _submit_json_proxy("/generate_music_only", body, "audio", background_tasks)


@app.post("/proxy/generate_scene_from_image")
async def proxy_generate_scene_from_image(
        background_tasks: BackgroundTasks,
        image: UploadFile = File(...),
        scene_name: str = Form(...),
        image_prompt: str = Form(""),
        world_prompt: str = Form(""),
        _: str = Depends(verify_token),
):
    file_bytes = await image.read()
    files = {
        "image": (image.filename or "image.png", io.BytesIO(file_bytes), image.content_type or "application/octet-stream")
    }
    data = {
        "scene_name": scene_name,
        "image_prompt": image_prompt or "",
        "world_prompt": world_prompt or "",
    }
    return _submit_multipart_proxy("/generate_scene_from_image", files, data, "space", background_tasks)


@app.get("/proxy/tasks")
def proxy_list_tasks(limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0), _: str = Depends(verify_token)):
    resp = requests.get(
        _proxy_join_url(HUNYUAN_WORLD_BASE, f"/tasks?limit={limit}&offset={offset}"),
        headers=_proxy_headers(),
        timeout=60,
    )
    txt = resp.text or ""
    if not resp.ok:
        raise HTTPException(status_code=resp.status_code, detail=txt[:500] or f"远端任务列表获取失败: {resp.status_code}")
    try:
        data = resp.json()
    except Exception:
        raise HTTPException(status_code=502, detail=f"远端任务列表不是合法 JSON: {txt[:300]}")
    tasks = data.get("tasks") if isinstance(data, dict) else None
    iterable = tasks if isinstance(tasks, list) else (data if isinstance(data, list) else data.get("items", []) if isinstance(data, dict) else [])
    for item in iterable:
        task_id = item.get("task_id")
        task_kind = _PROXY_TASK_KIND.get(task_id)
        if not task_kind:
            output_files = item.get("output_files") or {}
            if any(k in output_files for k in ["music", "background_music"]):
                task_kind = "audio"
            elif output_files:
                task_kind = "space"
        if task_id:
            item["proxy_poll_url"] = f"/proxy/tasks/{task_id}"
        if task_kind and str(item.get("status") or "").lower() == "completed":
            _download_task_outputs(item, task_kind)
    return data


@app.get("/proxy/tasks/{task_id}")
def proxy_task_detail(task_id: str, _: str = Depends(verify_token)):
    task = _fetch_remote_task(task_id)
    task_kind = _PROXY_TASK_KIND.get(task_id)
    if not task_kind:
        output_files = task.get("output_files") or {}
        if any(k in output_files for k in ["music"]):
            task_kind = "audio"
        elif output_files:
            task_kind = "space"
    if task_kind and str(task.get("status") or "").lower() == "completed":
        _download_task_outputs(task, task_kind)
    if task_kind:
        task["proxy_poll_url"] = f"/proxy/tasks/{task_id}"
    return task


@app.get("/downloads/{task_kind}/{task_id}/{filename}")
def proxy_download_local_file(task_kind: str, task_id: str, filename: str, _: str = Depends(verify_token_flexible)):
    base_dir = {
        "space": SPACE_DOWNLOAD_DIR,
        "audio": AUDIO_DOWNLOAD_DIR,
        "model3d": MODEL3D_DOWNLOAD_DIR,
        "song": SONG_DOWNLOAD_DIR,
    }.get(task_kind)
    if not base_dir:
        raise HTTPException(status_code=404, detail="未知下载类型")
    safe_name = os.path.basename(filename)
    file_path = os.path.abspath(os.path.join(base_dir, task_id, safe_name))
    task_root = os.path.abspath(os.path.join(base_dir, task_id))
    if not file_path.startswith(task_root):
        raise HTTPException(status_code=400, detail="非法文件路径")
    if not os.path.exists(file_path):
        raise HTTPException(status_code=404, detail="文件不存在")
    media_type, _ = mimetypes.guess_type(file_path)
    return FileResponse(file_path, media_type=media_type or "application/octet-stream", filename=safe_name)


# ---------------------------------------------------------------------------
# 额外的聊天接口：阻塞式文本返回
#
# 为了保持与 app_voice_dify 的兼容性，这里新增了 /chat/send 和 /chat/params
# 两个端点。/chat/send 用于向 Dify 发送一次完整的用户消息，并等待整
# 个回复返回。/chat/params 用于调试，查看指定 app_id 的参数。

@app.get("/chat/params")
def chat_params(app_id: Optional[str] = Query(None, description="覆盖 DIFY_APP_ID")):
    """调试用：拉取 Dify 应用参数，确认是否存在 prompt 变量。"""
    # 此接口主要用于确认 Dify 应用设置中是否有 prompt 变量。
    # 若未配置 DIFY_API_BASE 或 DIFY_API_KEY，返回相应错误。
    app_id = (app_id or os.getenv("DIFY_APP_ID", "")).strip()
    if not app_id:
        raise HTTPException(status_code=400, detail="DIFY_APP_ID is not set")
    base_v1 = _dify_normalize_base(DIFY_API_BASE)
    url = _dify_join_url(base_v1, "apps", app_id, "parameters")
    code, text, js = _dify_request_json("GET", url, None)
    if 200 <= code < 300 and isinstance(js, dict):
        return js
    raise HTTPException(status_code=502, detail=f"params error {code}: {text[:400]}")


@app.post("/chat/send")
def chat_send(
        body: Dict[str, Any] = Body(..., example={
            "message": "介绍一下你自己",
            "system_prompt": "你是小美，今年二十岁。",
            "conversation_id": None,
            "user_id": "web-user-1"
        })
):
    """
    向 Dify 发送阻塞式消息，直接返回完整回答。该接口等价于 app_voice_dify 中
    的 /chat/send。
    """
    message = (body.get("message") or "").strip()
    system_prompt = body.get("system_prompt") or ""
    conversation_id = body.get("conversation_id")
    user_id = (body.get("user_id") or DIFY_USER_ID).strip() or DIFY_USER_ID
    if not message:
        raise HTTPException(status_code=400, detail="message is empty")
    if not DIFY_API_KEY or DIFY_API_KEY == "sk-please-set-dify-key":
        raise HTTPException(status_code=400, detail="DIFY_API_KEY is not set")
    data = _dify_call_blocking(message, system_prompt, conversation_id, user_id)
    answer = data.get("answer") or data.get("output") or ""
    conv_id = data.get("conversation_id") or conversation_id
    endpoint = data.get("_endpoint", "")
    return {"ok": True, "answer": answer, "conversation_id": conv_id, "endpoint": endpoint, "raw": data}



# ================== 音频工具 ==================
def _ffmpeg(cmd: List[str]):
    subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def ffmpeg_to_wav16(input_path: str) -> str:
    """任何输入转为 16k 单声道 PCM16 WAV"""
    out = os.path.join(tempfile.gettempdir(), f"{uuid.uuid4().hex}_16k.wav")
    _ffmpeg(["ffmpeg", "-y", "-i", input_path, "-ac", "1", "-ar", "16000", "-f", "wav", out])
    return out


def ensure_wav_16k_mono_pcm16(input_path: str) -> str:
    """尽量用 torchaudio，失败则用 ffmpeg"""
    if _HAS_TORCHAUDIO:
        try:
            out = os.path.join(tempfile.gettempdir(), f"{uuid.uuid4().hex}_16k.wav")
            waveform, sr = torchaudio.load(input_path)
            if waveform.size(0) > 1:
                waveform = waveform.mean(dim=0, keepdim=True)
            if sr != 16000:
                waveform = torchaudio.functional.resample(waveform, sr, 16000)
            sf.write(out, waveform.squeeze(0).numpy(), 16000, subtype="PCM_16")
            return out
        except Exception as e:
            logger.warning(f"[audio] torchaudio 失败，用 ffmpeg：{e}")
    return ffmpeg_to_wav16(input_path)


def need_ffmpeg(filename: str, content_type: Optional[str]) -> bool:
    """判断是否可能为容器/压缩格式，需走 ffmpeg"""
    ext = (os.path.splitext(filename)[1] or "").lower()
    ct = (content_type or "").lower()
    return ext in [".webm", ".mp4", ".m4a", ".ogg", ".oga", ".mov"] or any(
        k in ct for k in ["webm", "ogg", "mp4", "aac"]
    )


# ================== 说话人元数据 + 缓存 ==================
def spk_dir(spk_id: str) -> str:
    return os.path.join(SPEAKER_DIR, spk_id)


def spk_meta_path(spk_id: str) -> str:
    return os.path.join(spk_dir(spk_id), "meta.json")


def spk_wav_path(spk_id: str) -> str:
    return os.path.join(spk_dir(spk_id), "ref_16k.wav")


def load_json(path: str, default: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    if not os.path.exists(path):
        return default or {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default or {}


def save_json(path: str, data: Dict[str, Any]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


class _RefEntry:
    __slots__ = ("wav_bytes", "updated_at", "prompt_text", "size")

    def __init__(self, wav_bytes: bytes, updated_at: int, prompt_text: str):
        self.wav_bytes = wav_bytes
        self.updated_at = updated_at
        self.prompt_text = prompt_text or ""
        self.size = len(wav_bytes)


_REF_CACHE: Dict[str, _RefEntry] = {}
_REF_LOCK = threading.RLock()
_REF_MAX = int(os.getenv("REF_CACHE_MAX", "64"))


def _load_ref_bytes_no_cache(spk_id: str) -> Tuple[bytes, Dict[str, Any]]:
    meta = load_json(spk_meta_path(spk_id), None)
    if not meta:
        raise HTTPException(status_code=404, detail="spk_id 不存在")
    refp = spk_wav_path(spk_id)
    if not os.path.exists(refp):
        raise HTTPException(status_code=404, detail="缺少参考音频")
    with open(refp, "rb") as f:
        b = f.read()
    return b, meta


def _get_ref_cached(spk_id: str) -> Tuple[bytes, str, int]:
    """从内存缓存中读取参考音频字节；若元数据时间戳变化则重载"""
    with _REF_LOCK:
        ent = _REF_CACHE.get(spk_id)
        meta = load_json(spk_meta_path(spk_id), None)
        if not meta:
            raise HTTPException(status_code=404, detail="spk_id 不存在")
        ts = int(meta.get("updated_at") or meta.get("created_at") or 0)
        if ent and ent.updated_at == ts:
            return ent.wav_bytes, ent.prompt_text, ts
        wav_bytes, _ = _load_ref_bytes_no_cache(spk_id)
        if len(_REF_CACHE) >= _REF_MAX:
            _REF_CACHE.pop(next(iter(_REF_CACHE)))
        _REF_CACHE[spk_id] = _RefEntry(wav_bytes, ts, meta.get("prompt_text", ""))
        return wav_bytes, meta.get("prompt_text", ""), ts


def _invalidate_ref(spk_id: str):
    with _REF_LOCK:
        _REF_CACHE.pop(spk_id, None)


def _preload_existing_speakers():
    """启动预加载已有说话人到内存缓存"""
    cnt = 0
    if not os.path.isdir(SPEAKER_DIR):
        return
    for sid in os.listdir(SPEAKER_DIR):
        d = spk_dir(sid)
        if not os.path.isdir(d):
            continue
        meta = load_json(spk_meta_path(sid), None)
        wavp = spk_wav_path(sid)
        if not meta or not os.path.exists(wavp):
            continue
        try:
            with open(wavp, "rb") as f:
                b = f.read()
            ts = int(meta.get("updated_at") or meta.get("created_at") or int(time.time()))
            with _REF_LOCK:
                if len(_REF_CACHE) >= _REF_MAX:
                    _REF_CACHE.pop(next(iter(_REF_CACHE)))
                _REF_CACHE[sid] = _RefEntry(b, ts, meta.get("prompt_text", ""))
            cnt += 1
        except Exception as e:
            logger.warning(f"[preload] {sid} 失败：{e}")
    logger.info(f"[preload] 预加载 {cnt} 个说话人")


_preload_existing_speakers()

# ================== 句子切分（只按常用标点；不截断首句） ==================
# ①：在文件顶部附近，替换配置与正则
# 强句读：句号/问号/感叹号（推荐默认只按它们切成“完整句”）
_SENT_STRONG = "，,、；;：:。！？!?"
# 弱句读：逗号/顿号/分号/冒号（如需更快首包，可打开）
_SENT_WEAK = "，,、；;：:"
# 是否启用“弱句读”一起切（0=关闭，只按强句读；1=开启，逗号等也切）
SPLIT_USE_WEAK = os.getenv("SPLIT_USE_WEAK", "0") == "1"

# 零宽断点：在标点之后直接切分，不要求有空格
_SENT_BOUNDARY = re.compile(
    rf"(?<=[{_SENT_STRONG}{_SENT_WEAK if SPLIT_USE_WEAK else ''}])"
)


def split_for_streaming(text: str) -> list[str]:
    """按标点切句：默认只按强句读；需要更细可设置 SPLIT_USE_WEAK=1"""
    t = (text or "").strip()
    if not t:
        return []
    # 直接在边界切，保留标点到句子里；去掉空串
    parts = [s.strip() for s in _SENT_BOUNDARY.split(t) if s.strip()]
    return parts


# ================== FunASR 识别（可选） ==================
# 说明：若未配置 FUNASR_WS_URL，则直接返回空字符串，不影响注册流程（允许手填 prompt_text）
CHUNK_SIZE = [5, 10, 5]
CHUNK_INTERVAL = 10
ENC_CHUNK_LOOK_BACK = 4
DEC_CHUNK_LOOK_BACK = 0
USE_ITN = True
SLEEP_PER_CHUNK_S = 0.0
RECV_TIMEOUT_S = 90.0
POST_FINAL_GRACE_S = 2.0


async def funasr_recognize_from_wav16(wav16_pcm16_path: str, ws_url: str = FUNASR_WS_URL) -> str:
    if not ws_url:
        logger.warning("[ASR] 跳过识别：FUNASR_WS_URL 未配置")
        return ""
    try:
        with open(wav16_pcm16_path, "rb") as f:
            wav_bytes = f.read()
        if len(wav_bytes) < 44:
            raise RuntimeError("无效 WAV")
        data_bytes = wav_bytes[44:]
        try:
            sr = sf.info(wav16_pcm16_path).samplerate
        except Exception:
            sr = 16000

        stride = int(60 * CHUNK_SIZE[1] / CHUNK_INTERVAL / 1000 * sr * 2)
        if stride <= 0:
            stride = len(data_bytes)
        chunk_num = (len(data_bytes) - 1) // stride + 1

        ssl_ctx = None
        if ws_url.startswith("wss://"):
            ssl_ctx = ssl.SSLContext()
            ssl_ctx.check_hostname = False
            ssl_ctx.verify_mode = ssl.CERT_NONE

        async with websockets.connect(
                ws_url, subprotocols=["binary"], ping_interval=None, ssl=ssl_ctx
        ) as ws:
            first_msg = {
                "mode": "offline",
                "chunk_size": CHUNK_SIZE,
                "chunk_interval": CHUNK_INTERVAL,
                "encoder_chunk_look_back": ENC_CHUNK_LOOK_BACK,
                "decoder_chunk_look_back": DEC_CHUNK_LOOK_BACK,
                "audio_fs": int(sr),
                "wav_name": "ref",
                "wav_format": "pcm",
                "is_speaking": True,
                "hotwords": "",
                "itn": USE_ITN,
            }
            await ws.send(json.dumps(first_msg))
            for i in range(chunk_num):
                beg = i * stride
                await ws.send(data_bytes[beg: beg + stride])
                if SLEEP_PER_CHUNK_S > 0:
                    await asyncio.sleep(SLEEP_PER_CHUNK_S)
            await ws.send(json.dumps({"is_speaking": False}))

            acc, final = "", False
            while True:
                timeout = POST_FINAL_GRACE_S if final else RECV_TIMEOUT_S
                try:
                    msg = await asyncio.wait_for(ws.recv(), timeout=timeout)
                except asyncio.TimeoutError:
                    break
                except (websockets.ConnectionClosedOK, websockets.ConnectionClosed):
                    break
                try:
                    data = json.loads(msg)
                except Exception:
                    continue
                t = data.get("text", "")
                if t:
                    acc += t
                if data.get("is_final", False):
                    final = True
            return acc.strip()
    except Exception as e:
        logger.exception(f"[ASR] 失败：{e}")
        return ""


# ================== CosyVoice HTTP 调用 + 段淡入淡出 ==================

# def _cosyvoice_post(prompt_wav: io.BufferedIOBase, tts_text: str, prompt_text: str, stream: bool):
#     """复用全局 COSY_SESSION 发起请求。保持 keep-alive。"""
#     global _last_cosy_ts
    
#     # 【核心修复】构造表单参数，显式告诉 CosyVoice 服务端：我要流式！
#     # 如果不加这一行，服务端可能不知道你要流式，导致返回 0 字节或阻塞。
#     form_data = {
#         "tts_text": tts_text, 
#         "prompt_text": prompt_text,
#         "stream": "true" if stream else "false" 
#     }
    
#     resp = COSY_SESSION.post(
#         COSYVOICE_URL,
#         data=form_data,  # 使用包含 stream 参数的新表单数据
#         files={"prompt_wav": ("prompt.wav", prompt_wav, "application/octet-stream")},
#         stream=stream,   # 这是告诉 requests 库客户端也要流式接收
#         timeout=300,
#     )
#     _last_cosy_ts = time.time()
#     return resp


def _cosyvoice_post(prompt_wav: io.BufferedIOBase, tts_text: str, prompt_text: str, stream: bool):
    """复用全局 COSY_SESSION 发起请求。保持 keep-alive。"""
    global _last_cosy_ts
    resp = COSY_SESSION.post(
        COSYVOICE_URL,
        data={"tts_text": tts_text, "prompt_text": prompt_text},
        files={"prompt_wav": ("prompt.wav", prompt_wav, "application/octet-stream")},
        stream=stream,
        timeout=300,
    )
    _last_cosy_ts = time.time()
    return resp

def _fade_in_bytes(head_bytes: bytes, sr: int, ms: int) -> bytes:
    if ms <= 0 or not head_bytes:
        return head_bytes
    n = int(sr * ms / 1000)
    buf = bytearray(head_bytes)
    samples = min(len(buf) // 2, n)
    for i in range(samples):
        amp = i / float(samples)  # 0->1 线性
        lo = buf[2 * i]
        hi = buf[2 * i + 1]
        s = (hi << 8) | lo
        if s & 0x8000:
            s = -((~s & 0xFFFF) + 1)
        s = int(s * amp)
        s = max(-32768, min(32767, s))
        v = s & 0xFFFF
        buf[2 * i] = v & 0xFF
        buf[2 * i + 1] = (v >> 8) & 0xFF
    return bytes(buf)


def _fade_out_append(sr: int, ms: int) -> bytes:
    """尾部追加近似静音的 ramp，避免突变。"""
    if ms <= 0:
        return b""
    n = int(sr * ms / 1000)
    return (np.zeros(n, dtype=np.int16)).tobytes()


def cosyvoice_stream_pcm_from_bytes(
        prompt_bytes: bytes, tts_text: str, prompt_text: str, req_id: str, apply_fade: bool = True
) -> Iterator[bytes]:
    """
    旧的“连续流”模式：直接边到边转发 CosyVoice 的 PCM，
    首包做淡入、尾部做淡出，段间可选守护静音（由调用方负责）。
    """
    resp = _cosyvoice_post(io.BytesIO(prompt_bytes), tts_text, prompt_text, stream=True)
    if resp.status_code != 200:
        detail = resp.text[:500]
        logger.error(f"[TTS][{req_id}] HTTP {resp.status_code} body={detail}")
        raise RuntimeError(f"CosyVoice 调用失败: HTTP {resp.status_code}, body={detail}")

    try:
        first = True
        buf0 = b""
        need_head_bytes = int(COSYVOICE_OUT_SR * FADE_MS / 1000) * 2

        for chunk in resp.iter_content(STREAM_CHUNK_BYTES):
            if not chunk:
                continue
            if apply_fade and first:
                buf0 += chunk
                if len(buf0) < need_head_bytes:
                    continue  # 再攒一点
                head = buf0[:need_head_bytes]
                rest = buf0[need_head_bytes:]
                head = _fade_in_bytes(head, COSYVOICE_OUT_SR, FADE_MS)
                yield head
                if rest:
                    yield rest
                first = False
                buf0 = b""
            else:
                yield chunk

        if apply_fade:
            yield _fade_out_append(COSYVOICE_OUT_SR, FADE_MS)
    finally:
        try:
            resp.close()
        except Exception:
            pass


def _synthesize_one_sentence_bytes(
        prompt_bytes: bytes, tts_text: str, prompt_text: str, req_id: str
) -> bytes:
    """
    ★ 单句合成：完整拉取成 PCM 字节，并在首尾做淡入/淡出。
    返回：S16LE mono @ COSYVOICE_OUT_SR 的 bytes
    """
    resp = _cosyvoice_post(io.BytesIO(prompt_bytes), tts_text, prompt_text, stream=True)
    if resp.status_code != 200:
        detail = resp.text[:500]
        raise RuntimeError(f"CosyVoice 调用失败: HTTP {resp.status_code}, body={detail}")
    try:
        chunks = []
        need_head_bytes = max(1, int(COSYVOICE_OUT_SR * FADE_MS / 1000) * 2)
        head_buf = b""
        head_done = False
        for chunk in resp.iter_content(STREAM_CHUNK_BYTES):
            if not chunk:
                continue
            if not head_done and FADE_MS > 0:
                head_buf += chunk
                if len(head_buf) < need_head_bytes:
                    continue
                head = _fade_in_bytes(head_buf[:need_head_bytes], COSYVOICE_OUT_SR, FADE_MS)
                rest = head_buf[need_head_bytes:]
                chunks.append(head)
                if rest:
                    chunks.append(rest)
                head_done = True
                head_buf = b""
            else:
                chunks.append(chunk)
        if FADE_MS > 0:
            chunks.append(_fade_out_append(COSYVOICE_OUT_SR, FADE_MS))
        return b"".join(chunks)
    finally:
        try:
            resp.close()
        except Exception:
            pass


# ================== 新：帧化“逐句流” ==================
# 帧头：MAGIC(4字节 'VSEG') + LEN(uint32 little-endian)，然后接 LEN 字节的句子 PCM
MAGIC = b"VSEG"
HDR_SIZE = 8


def _frame_header(length: int) -> bytes:
    return MAGIC + struct.pack("<I", int(length))


def stream_sentences_as_framed(
        prompt_bytes: bytes, segments: List[str], prompt_text: str, req_id: str
) -> Iterator[bytes]:
    """
    ★ 逐句合成 -> 逐句输出（帧化）：
    每句帧 = [ 'VSEG'(4) | len(uint32LE) | PCM bytes(len) ]
    """
    for i, seg in enumerate(segments):
        logger.info(f"[TTS][{req_id}] sentence {i + 1}/{len(segments)}: {seg}")
        pcm = _synthesize_one_sentence_bytes(prompt_bytes, seg, prompt_text, req_id)
        yield _frame_header(len(pcm))
        yield pcm


# ================== 保活（可选） ==================
def _get_any_prompt() -> Optional[Tuple[bytes, str]]:
    with _REF_LOCK:
        for _, ent in _REF_CACHE.items():
            return ent.wav_bytes, ent.prompt_text
    if WARMUP_SPK_ID:
        try:
            b, txt, _ = _get_ref_cached(WARMUP_SPK_ID)
            return b, txt
        except Exception:
            return None
    return None


def _warm_once():
    got = _get_any_prompt()
    if not got:
        return
    b, txt = got
    rid = f"warm-{_mk_req_id()}"
    try:
        resp = _cosyvoice_post(io.BytesIO(b), WARMUP_TEXT, txt, stream=True)
        for _ in resp.iter_content(256):
            break
        try:
            resp.close()
        except Exception:
            pass
        logger.info(f"[WARMUP][{rid}] ok")
    except Exception as e:
        logger.warning(f"[WARMUP][{rid}] fail: {e}")


def _keepalive_worker():
    while True:
        try:
            if time.time() - _last_cosy_ts > KEEPALIVE_SECS:
                _warm_once()
        except Exception:
            pass
        time.sleep(max(10, KEEPALIVE_SECS // 2))


if WARM_KEEPALIVE:
    threading.Thread(target=_keepalive_worker, daemon=True).start()


# ================== 健康检查 & Favicon ==================
@app.get("/health")
def health():
    return {
        "ok": True,
        "funasr": FUNASR_WS_URL or "(disabled)",
        "cosyvoice": COSYVOICE_URL,
        "cache_size": len(_REF_CACHE),
        "fade_ms": FADE_MS,
        "guard_sil_ms": GUARD_SIL_MS,
        "stream_chunk_bytes": STREAM_CHUNK_BYTES,
    }


@app.get("/favicon.ico", include_in_schema=False)
def favicon_empty():
    return Response(status_code=204)


# ================== 说话人管理 ==================
@app.get("/speakers")
def speakers_list(_: Dict[str, Any] = Depends(verify_token)):
    items = []
    if os.path.isdir(SPEAKER_DIR):
        for sid in os.listdir(SPEAKER_DIR):
            d = spk_dir(sid)
            if not os.path.isdir(d):
                continue
            meta = load_json(spk_meta_path(sid), {})
            refp = spk_wav_path(sid)
            has_ref = os.path.exists(refp)
            size = os.path.getsize(refp) if has_ref else 0
            items.append(
                {
                    "spk_id": sid,
                    "has_ref": has_ref,
                    "ref_size": size,
                    "prompt_text": meta.get("prompt_text", ""),
                    "created_at": meta.get("created_at"),
                    "updated_at": meta.get("updated_at"),
                }
            )
    items.sort(key=lambda x: (x.get("updated_at") or 0), reverse=True)
    return {"items": items, "count": len(items)}


@app.get("/speakers/{spk_id}")
def speakers_get(spk_id: str, _: Dict[str, Any] = Depends(verify_token)):
    meta = load_json(spk_meta_path(spk_id), None)
    if not meta:
        raise HTTPException(status_code=404, detail="spk_id 不存在")
    return {
        "spk_id": spk_id,
        "meta": meta,
        "has_ref": os.path.exists(spk_wav_path(spk_id)),
    }


@app.put("/speakers/{spk_id}")
def speakers_update_text(spk_id: str, payload: Dict[str, Any] = Body(...), _: Dict[str, Any] = Depends(require_admin)):
    meta_p = spk_meta_path(spk_id)
    meta = load_json(meta_p, None)
    if not meta:
        raise HTTPException(status_code=404, detail="spk_id 不存在")
    new_text = (payload or {}).get("prompt_text", "")
    if not new_text:
        raise HTTPException(status_code=400, detail="prompt_text 不能为空")
    meta["prompt_text"] = new_text
    meta["updated_at"] = int(time.time())
    save_json(meta_p, meta)
    with _REF_LOCK:
        ent = _REF_CACHE.get(spk_id)
        if ent:
            ent.prompt_text = new_text
            ent.updated_at = meta["updated_at"]
    return {"ok": True, "spk_id": spk_id, "prompt_text": new_text}

# 新增：重命名说话人 ID，并可同时更新 prompt_text
@app.put("/speakers/{spk_id}/rename")
def speakers_rename(spk_id: str, payload: Dict[str, Any] = Body(...), _: Dict[str, Any] = Depends(require_admin)):
    """
    将已有的说话人 spk_id 更名为新的 spk_id，可同时更新 prompt_text。

    请求体参数：
    - new_id: 新的 spk_id
    - prompt_text: 更新后的参考文本（可留空，则保持原文本）

    返回：{"ok": True, "spk_id": new_id, "prompt_text": prompt_text}
    """
    if payload is None:
        raise HTTPException(status_code=400, detail="missing body")
    new_id = (payload.get("new_id") or "").strip()
    new_text = (payload.get("prompt_text") or "").strip()
    if not new_id:
        raise HTTPException(status_code=400, detail="new_id 不能为空")
    # 如果只是更新文本而 id 不变，复用 update
    if new_id == spk_id:
        # 调用原有更新函数逻辑
        if not new_text:
            raise HTTPException(status_code=400, detail="prompt_text 不能为空")
        meta_p = spk_meta_path(spk_id)
        meta = load_json(meta_p, None)
        if not meta:
            raise HTTPException(status_code=404, detail="spk_id 不存在")
        meta["prompt_text"] = new_text
        meta["updated_at"] = int(time.time())
        save_json(meta_p, meta)
        with _REF_LOCK:
            ent = _REF_CACHE.get(spk_id)
            if ent:
                ent.prompt_text = new_text
                ent.updated_at = meta["updated_at"]
        return {"ok": True, "spk_id": spk_id, "prompt_text": new_text}
    # 检查旧 id 是否存在
    old_dir = spk_dir(spk_id)
    if not os.path.isdir(old_dir):
        raise HTTPException(status_code=404, detail="spk_id 不存在")
    # 检查新 id 是否已存在
    new_dir = spk_dir(new_id)
    if os.path.exists(new_dir):
        raise HTTPException(status_code=400, detail="new_id 已存在")
    # 重命名目录
    try:
        os.rename(old_dir, new_dir)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"重命名失败: {e}")
    # 更新 meta：如果 meta.json 存在则修改 prompt_text 与 updated_at
    meta_p = spk_meta_path(new_id)
    meta = load_json(meta_p, None) or {}
    if new_text:
        meta["prompt_text"] = new_text
    # 如果没有 prompt_text 字段，则保证有空字符串
    if "prompt_text" not in meta:
        meta["prompt_text"] = new_text or ""
    meta["updated_at"] = int(time.time())
    save_json(meta_p, meta)
    # 更新内存缓存
    with _REF_LOCK:
        ent = _REF_CACHE.pop(spk_id, None)
        if ent:
            ent.prompt_text = meta.get("prompt_text", "")
            _REF_CACHE[new_id] = ent
    return {"ok": True, "spk_id": new_id, "prompt_text": meta.get("prompt_text", "")}


@app.delete("/speakers/{spk_id}")
def speakers_delete(spk_id: str, _: Dict[str, Any] = Depends(require_admin)):
    d = spk_dir(spk_id)
    if not os.path.isdir(d):
        raise HTTPException(status_code=404, detail="spk_id 不存在")
    shutil.rmtree(d)
    _invalidate_ref(spk_id)
    return {"ok": True, "deleted": spk_id}


@app.post("/speakers/register")
async def speakers_register(
        request: Request,
        audio: UploadFile = File(...),
        spk_id: Optional[str] = Form(None),
        prompt_text: Optional[str] = Form(None),
        _: Dict[str, Any] = Depends(require_admin),
):
    """
    注册说话人：
    - 上传参考音频（可容器格式，自动转 16k/单声道/PCM16）
    - prompt_text 为空时尝试 FunASR 识别（未配置 FUNASR_WS_URL 则跳过）
    - 保存到本地 data/speakers/<spk_id> 并写入内存缓存
    """
    req_id = _mk_req_id()
    if not spk_id:
        spk_id = uuid.uuid4().hex
    d = spk_dir(spk_id)
    os.makedirs(d, exist_ok=True)
    tmp_raw = os.path.join(tempfile.gettempdir(), f"{uuid.uuid4().hex}_{audio.filename}")
    tmp_16k = None
    try:
        with open(tmp_raw, "wb") as f:
            f.write(await audio.read())
        tmp_16k = (
            ffmpeg_to_wav16(tmp_raw)
            if need_ffmpeg(audio.filename, audio.content_type)
            else ensure_wav_16k_mono_pcm16(tmp_raw)
        )

        if not prompt_text:
            prompt_text = await funasr_recognize_from_wav16(tmp_16k, FUNASR_WS_URL)
            logger.info(f"[REG][{req_id}] ASR='{prompt_text}'")
        if not prompt_text:
            raise HTTPException(status_code=502, detail="未提供参考文本，且 FunASR 未识别到文本")

        shutil.copyfile(tmp_16k, spk_wav_path(spk_id))
        now = int(time.time())
        meta = {
            "spk_id": spk_id,
            "prompt_text": prompt_text,
            "created_at": now,
            "updated_at": now,
        }
        save_json(spk_meta_path(spk_id), meta)

        with open(spk_wav_path(spk_id), "rb") as f:
            b = f.read()
        with _REF_LOCK:
            if len(_REF_CACHE) >= _REF_MAX:
                _REF_CACHE.pop(next(iter(_REF_CACHE)))
            _REF_CACHE[spk_id] = _RefEntry(b, now, prompt_text)

        return {"spk_id": spk_id, "prompt_text": prompt_text, "req_id": req_id}
    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"[/speakers/register][{req_id}] error")
        return JSONResponse(status_code=500, content={"error": str(e), "req_id": req_id})
    finally:
        for p in (tmp_raw, tmp_16k):
            if p and os.path.exists(p):
                try:
                    os.remove(p)
                except Exception:
                    pass


# ================== 零样本合成（上传参考音频）— 同步保存 WAV ==================
def cosyvoice_infer_zero_shot_from_bytes(
        prompt_bytes: bytes,
        tts_text: str,
        prompt_text: str,
        out_wav: str,
        req_id: str = "",
) -> str:
    """
    用参考音频字节 + prompt_text 做 zero-shot 合成，写 WAV（S16LE/mono）。
    - 期望 CosyVoice 返回 S16LE mono 的原始 PCM 流。
    - 采样率优先从响应头 `X-Sample-Rate`/`X-Audio-Sample-Rate` 读取，否则使用 COSYVOICE_OUT_SR。
    """
    sess = COSY_SESSION
    url = COSYVOICE_URL
    default_sr = COSYVOICE_OUT_SR

    resp = sess.post(
        url,
        data={"tts_text": tts_text, "prompt_text": prompt_text},
        files={"prompt_wav": ("prompt.wav", io.BytesIO(prompt_bytes), "application/octet-stream")},
        stream=True,
        timeout=300,
    )
    if resp.status_code != 200:
        detail = resp.text[:500]
        logger.error(f"[TTS][{req_id}] HTTP {resp.status_code} body={detail}")
        raise RuntimeError(f"CosyVoice 调用失败: HTTP {resp.status_code}, body={detail}")

    try:
        try:
            sr = int(
                resp.headers.get("X-Sample-Rate")
                or resp.headers.get("X-Audio-Sample-Rate")
                or default_sr
            )
        except Exception:
            sr = default_sr

        # 用标准库 wave 写，最小依赖
        import wave

        with wave.open(out_wav, "wb") as w:
            w.setnchannels(1)
            w.setsampwidth(2)  # s16le
            w.setframerate(sr)
            for chunk in resp.iter_content(1024):
                if chunk:
                    w.writeframes(chunk)

        logger.info(f"[TTS][{req_id}] saved wav -> {out_wav} @ {sr}Hz")
        return out_wav
    finally:
        try:
            resp.close()
        except Exception:
            pass


# ================== 合成端点：上传参考音频 ==================
@app.post("/clone")
async def clone_voice(
        request: Request,
        audio: UploadFile = File(...),
        text: str = Form(...),
        _: Dict[str, Any] = Depends(verify_token),
):
    """
    同步合成：上传参考音频 + 文本 -> 返回 WAV 文件
    """
    req_id = _mk_req_id()
    tmp_raw = os.path.join(tempfile.gettempdir(), f"{uuid.uuid4().hex}_{audio.filename}")
    tmp_16k = None
    out_path = os.path.join(tempfile.gettempdir(), f"{uuid.uuid4().hex}_result.wav")
    try:
        with open(tmp_raw, "wb") as f:
            f.write(await audio.read())
        tmp_16k = (
            ffmpeg_to_wav16(tmp_raw)
            if need_ffmpeg(audio.filename, audio.content_type)
            else ensure_wav_16k_mono_pcm16(tmp_raw)
        )
        asr_text = await funasr_recognize_from_wav16(tmp_16k, FUNASR_WS_URL)
        if not asr_text:
            raise HTTPException(status_code=502, detail="FunASR 未识别到文本")
        with open(tmp_16k, "rb") as f:
            prompt_bytes = f.read()
        cosyvoice_infer_zero_shot_from_bytes(prompt_bytes, text, asr_text, out_path, req_id)
        return FileResponse(
            out_path, media_type="audio/wav", filename="result.wav", headers={"X-Request-ID": req_id}
        )
    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"[/clone][{req_id}] error")
        return JSONResponse(status_code=500, content={"error": str(e), "req_id": req_id})
    finally:
        for p in (tmp_raw, tmp_16k):
            if p and os.path.exists(p):
                try:
                    os.remove(p)
                except Exception:
                    pass


@app.post("/clone_stream")
async def clone_voice_stream(
        request: Request,
        audio: UploadFile = File(...),
        text: str = Form(...),
        framed: int = Query(1, description="1=按句帧化输出; 0=原始连续PCM流（兼容）"),
        _: Dict[str, Any] = Depends(verify_token),
):
    """
    兼容：上传参考音频的流式合成
    - 默认 framed=1：逐句帧化输出（推荐）
    - framed=0：原始连续 PCM 流（legacy）
    """
    req_id = _mk_req_id()
    tmp_raw = os.path.join(tempfile.gettempdir(), f"{uuid.uuid4().hex}_{audio.filename}")
    tmp_16k = None
    try:
        with open(tmp_raw, "wb") as f:
            f.write(await audio.read())
        tmp_16k = (
            ffmpeg_to_wav16(tmp_raw)
            if need_ffmpeg(audio.filename, audio.content_type)
            else ensure_wav_16k_mono_pcm16(tmp_raw)
        )
        asr_text = await funasr_recognize_from_wav16(tmp_16k, FUNASR_WS_URL)
        if not asr_text:
            raise HTTPException(status_code=502, detail="FunASR 未识别到文本")
        with open(tmp_16k, "rb") as f:
            prompt_bytes = f.read()

        segs = split_for_streaming(text)
        if not segs:
            raise HTTPException(status_code=400, detail="文本为空")

        if framed:
            # ★ 帧化句流
            def body_iter():
                for chunk in stream_sentences_as_framed(prompt_bytes, segs, asr_text, req_id):
                    yield chunk

            headers = {
                "X-Audio-Sample-Rate": str(COSYVOICE_OUT_SR),
                "X-Sample-Rate": str(COSYVOICE_OUT_SR),
                "X-Audio-Sample-Format": "s16le",
                "X-ASR-Text-B64": base64.b64encode(asr_text.encode("utf-8")).decode("ascii"),
                "X-Request-ID": req_id,
                "X-Segments": str(len(segs)),
                "X-Stream-Framed": "vseg8",
                "Cache-Control": "no-store",
            }
            return StreamingResponse(body_iter(), media_type="application/octet-stream", headers=headers)

        # 兼容：连续流 legacy
        first_resp = _cosyvoice_post(io.BytesIO(prompt_bytes), segs[0], asr_text, stream=True)
        if first_resp.status_code != 200:
            detail = first_resp.text[:500]
            first_resp.close()
            raise HTTPException(status_code=502, detail=f"CosyVoice返回{first_resp.status_code}：{detail}")

        def body_iter_legacy():
            try:
                first = True
                buf0 = b""
                need_head = int(COSYVOICE_OUT_SR * FADE_MS / 1000) * 2
                for chunk in first_resp.iter_content(STREAM_CHUNK_BYTES):
                    if not chunk:
                        continue
                    if first and FADE_MS > 0:
                        buf0 += chunk
                        if len(buf0) < need_head:
                            continue
                        head = _fade_in_bytes(buf0[:need_head], COSYVOICE_OUT_SR, FADE_MS)
                        yield head
                        rest = buf0[need_head:]
                        if rest:
                            yield rest
                        first = False
                        buf0 = b""
                    else:
                        yield chunk
                if FADE_MS > 0:
                    yield _fade_out_append(COSYVOICE_OUT_SR, FADE_MS)

                guard = b"\x00" * (int(COSYVOICE_OUT_SR * (GUARD_SIL_MS / 1000.0)) * 2)
                for seg in segs[1:]:
                    if guard:
                        yield guard
                    for c in cosyvoice_stream_pcm_from_bytes(prompt_bytes, seg, asr_text, req_id, apply_fade=True):
                        yield c
            finally:
                try:
                    first_resp.close()
                except Exception:
                    pass

        headers = {
            "X-Audio-Sample-Rate": str(COSYVOICE_OUT_SR),
            "X-Sample-Rate": str(COSYVOICE_OUT_SR),
            "X-Audio-Sample-Format": "s16le",
            "X-ASR-Text-B64": base64.b64encode(asr_text.encode("utf-8")).decode("ascii"),
            "X-Request-ID": req_id,
            "X-Segments": str(len(segs)),
            "Cache-Control": "no-store",
        }
        return StreamingResponse(body_iter_legacy(), media_type="application/octet-stream", headers=headers)

    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"[/clone_stream][{req_id}] error")
        return JSONResponse(status_code=500, content={"error": str(e), "req_id": req_id})
    finally:
        for p in (tmp_raw, tmp_16k):
            if p and os.path.exists(p):
                try:
                    os.remove(p)
                except Exception:
                    pass


# ================== 合成：spk_id（非流式/流式） ==================
@app.post("/synthesize")
def tts_with_spkid(spk_id: str = Form(...), text: str = Form(...), _: Dict[str, Any] = Depends(verify_token)):
    """
    非流式：合成完整 WAV 后再返回
    """
    prompt_bytes, prompt_text, _ = _get_ref_cached(spk_id)
    out_path = os.path.join(tempfile.gettempdir(), f"{uuid.uuid4().hex}_tts.wav")
    req_id = _mk_req_id()
    try:
        resp = _cosyvoice_post(io.BytesIO(prompt_bytes), text, prompt_text, stream=True)
        if resp.status_code != 200:
            raise HTTPException(status_code=502, detail=resp.text[:500])
        pcm = b"".join(resp.iter_content(1024))
        pcm_np = np.frombuffer(pcm, dtype=np.int16)
        sf.write(out_wav := out_path, pcm_np, samplerate=COSYVOICE_OUT_SR, subtype="PCM_16")
        return FileResponse(
            out_wav, media_type="audio/wav", filename="tts.wav", headers={"X-Request-ID": req_id}
        )
    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"[/synthesize][{req_id}] error")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/synthesize_stream")
def tts_with_spkid_stream(
        spk_id: str = Form(...),
        text: str = Form(...),
        framed: int = Query(1, description="1=按句帧化输出（默认）; 0=原始连续PCM流（兼容）"),
        _: Dict[str, Any] = Depends(verify_token),
):
# @app.post("/synthesize_stream")
# def tts_with_spkid_stream(
#         spk_id: str = Body(...),  # <--- 改成 Body
#         text: str = Body(...),    # <--- 改成 Body
#         framed: int = Query(1, description="1=按句帧化输出（默认）; 0=原始连续PCM流（兼容）"),
# ):
    """
    流式：默认“按句帧化”，逐句合成/逐句播放。
    - framed=1：推荐，句子完整，边界平滑，不会滋滋
    - framed=0：兼容旧的连续 PCM 流
    """
    prompt_bytes, prompt_text, _ = _get_ref_cached(spk_id)
    segs = split_for_streaming(text)
    if not segs:
        raise HTTPException(status_code=400, detail="文本为空")
    req_id = _mk_req_id()

    if framed:
        # ★ 帧化句流（默认）
        def body_iter():
            for chunk in stream_sentences_as_framed(prompt_bytes, segs, prompt_text, req_id):
                yield chunk

        headers = {
            "X-Audio-Sample-Rate": str(COSYVOICE_OUT_SR),
            "X-Sample-Rate": str(COSYVOICE_OUT_SR),
            "X-Audio-Sample-Format": "s16le",
            "X-ASR-Text-B64": base64.b64encode(prompt_text.encode("utf-8")).decode("ascii"),
            "X-Request-ID": req_id,
            "X-Segments": str(len(segs)),
            "X-Stream-Framed": "vseg8",
            "Cache-Control": "no-store",
        }
        return StreamingResponse(body_iter(), media_type="application/octet-stream", headers=headers)

    # ---------- 兼容：连续 PCM 流 legacy ----------
    first_resp = _cosyvoice_post(io.BytesIO(prompt_bytes), segs[0], prompt_text, stream=True)
    if first_resp.status_code != 200:
        detail = first_resp.text[:500]
        first_resp.close()
        raise HTTPException(status_code=502, detail=f"CosyVoice返回{first_resp.status_code}：{detail}")

    def body_iter_legacy():
        try:
            first = True
            buf0 = b""
            need_head = int(COSYVOICE_OUT_SR * FADE_MS / 1000) * 2
            for chunk in first_resp.iter_content(STREAM_CHUNK_BYTES):
                if not chunk:
                    continue
                if first and FADE_MS > 0:
                    buf0 += chunk
                    if len(buf0) < need_head:
                        continue
                    head = _fade_in_bytes(buf0[:need_head], COSYVOICE_OUT_SR, FADE_MS)
                    yield head
                    rest = buf0[need_head:]
                    if rest:
                        yield rest
                    first = False
                    buf0 = b""
                else:
                    yield chunk
            if FADE_MS > 0:
                yield _fade_out_append(COSYVOICE_OUT_SR, FADE_MS)

            guard = b"\x00" * (int(COSYVOICE_OUT_SR * (GUARD_SIL_MS / 1000.0)) * 2)
            for seg in segs[1:]:
                if guard:
                    yield guard
                for c in cosyvoice_stream_pcm_from_bytes(prompt_bytes, seg, prompt_text, req_id, apply_fade=True):
                    yield c
        finally:
            try:
                first_resp.close()
            except Exception:
                pass

    headers = {
        "X-Audio-Sample-Rate": str(COSYVOICE_OUT_SR),
        "X-Sample-Rate": str(COSYVOICE_OUT_SR),
        "X-Audio-Sample-Format": "s16le",
        "X-ASR-Text-B64": base64.b64encode(prompt_text.encode("utf-8")).decode("ascii"),
        "X-Request-ID": req_id,
        "X-Segments": str(len(segs)),
        "Cache-Control": "no-store",
    }
    return StreamingResponse(body_iter_legacy(), media_type="application/octet-stream", headers=headers)


# ======== 新增：/chat/start 保存系统提示词 ========
@app.post("/chat/start")
def chat_start(user_id: str = Form(...), system_prompt: str = Form(""), _: Dict[str, Any] = Depends(verify_token)):
    s = _sess_get(user_id)
    s["system_prompt"] = system_prompt or ""
    # 不重置已有 conversation_id；如需重置可传 reset=1
    return {"ok": True, "user_id": user_id, "conversation_id": s.get("conversation_id")}


# ======== 新增：/chat/ask_tts_stream  Dify→句缓冲→CosyVoice 按句帧化 ========
@app.post("/chat/ask_tts_stream")
def chat_ask_tts_stream(
        spk_id: str = Form(...),
        user_id: str = Form(...),
        user_text: str = Form(...),  # 这就是 FunASR 最终识别的这句
        _: Dict[str, Any] = Depends(verify_token),
):
    """
    关键桥接接口：
    - 读取 user_id 的 system_prompt / conversation_id
    - 连接 Dify SSE，边流 token 边句缓冲
    - 每句调用 CosyVoice 合成，使用我们统一的 VSEG 帧化格式逐句下发
    - 若有 WS 在线，将 llm_partial（token）推给前端更新打字效果
    - 前端若中断（AbortController），此生成器将自然结束
    """
    prompt_bytes, prompt_text, _ = _get_ref_cached(spk_id)
    sess = _sess_get(user_id)
    system_prompt = sess.get("system_prompt", "")
    conv_id = sess.get("conversation_id")

    req_id = _mk_req_id()

    # 合成时使用的标点，以便判定句子结束
    punct = SENT_STRONG + (SENT_WEAK if USE_WEAK else "")

    def body_iter():
        """
        内部生成器：迭代大模型 token，按句子切分并请求 CosyVoice 合成，逐句输出。
        同时在开始与结束时更新 _TTS_ACTIVE[user_id] 计数。
        当 _TTS_ACTIVE[user_id] > 0 时，会阻断 ASR 层传递 asr_final 事件，避免流式回答期间
        的语音识别结果误作下一轮输入。
        """
        # 缓存当前句子的 token 序列
        sent_buf: List[str] = []
        # 标记本次流式是否已在 _TTS_ACTIVE 中计数
        tts_marked = False
        try:
            # 在开始流式响应前，增加 TTS 活动计数
            # 避免多线程并发问题，使用 setdefault+incr
            _TTS_ACTIVE[user_id] = _TTS_ACTIVE.get(user_id, 0) + 1
            tts_marked = True
            # 连接 Dify，逐 token 读取
            tokens = dify_stream_chat(user_text, system_prompt, conv_id, user_id)
            for ev in tokens:
                et = ev.get("event")
                if et == "conv":
                    # 更新会话 ID
                    _sess_set(user_id, conversation_id=ev.get("id"))
                elif et == "token":
                    t = ev.get("text", "")
                    if not t:
                        continue
                    # 推送当前 token 到所有在线 WS，实现流式字幕
                    ws_list = _WS.get(user_id) or []
                    for _ws in list(ws_list):
                        try:
                            asyncio.run(_ws.send_text(json.dumps({"type": "llm_partial", "text": t})))
                        except Exception:
                            pass
                    sent_buf.append(t)
                    tail = "".join(sent_buf)
                    # 检查末尾是否含标点，切句
                    if any(p in tail[-3:] for p in punct):
                        text_piece = tail.strip()
                        if text_piece:
                            pcm = _synthesize_one_sentence_bytes(prompt_bytes, text_piece, prompt_text, req_id)
                            # 帧化输出
                            yield _frame_header(len(pcm))
                            yield pcm
                        sent_buf.clear()
                elif et == "done":
                    break
            # 处理最后一段尾巴
            tail = "".join(sent_buf).strip()
            if tail:
                # 提醒前端行结束
                ws_list = _WS.get(user_id) or []
                for _ws in list(ws_list):
                    try:
                        asyncio.run(_ws.send_text(json.dumps({"type": "llm_partial", "text": "\n"})))
                    except Exception:
                        pass
                pcm = _synthesize_one_sentence_bytes(prompt_bytes, tail, prompt_text, req_id)
                yield _frame_header(len(pcm))
                yield pcm
        except GeneratorExit:
            # 客户端中断
            logger.info(f"[/chat/ask_tts_stream][{req_id}] client aborted")
        except Exception as e:
            logger.exception(f"[/chat/ask_tts_stream][{req_id}] error: {e}")
        finally:
            # 流式结束或中断时，延迟减少 TTS 活动计数。由于 FunASR 识别存在延迟，
            # 若立即取消屏蔽会导致上一轮的 asr_final 被误认为新输入。
            if tts_marked:
                def dec_tts():
                    try:
                        cnt = _TTS_ACTIVE.get(user_id, 0)
                        if cnt > 1:
                            _TTS_ACTIVE[user_id] = cnt - 1
                        else:
                            _TTS_ACTIVE.pop(user_id, None)
                    except Exception:
                        pass
                # 如果设置了延迟，则启动定时器；否则立即执行
                try:
                    delay = POST_STREAM_DELAY_S
                except Exception:
                    delay = 0.0
                if delay and delay > 0:
                    try:
                        threading.Timer(delay, dec_tts).start()
                    except Exception:
                        # 回退到立即执行
                        dec_tts()
                else:
                    dec_tts()

    headers = {
        "X-Audio-Sample-Rate": str(COSYVOICE_OUT_SR),
        "X-Sample-Rate": str(COSYVOICE_OUT_SR),
        "X-Audio-Sample-Format": "s16le",
        "X-Request-ID": req_id,
        "X-Stream-Framed": "vseg8",
        "Cache-Control": "no-store",
    }
    return StreamingResponse(body_iter(), media_type="application/octet-stream", headers=headers)


# ======== 新增：WS /talk/ws  上行：PCM16  下行：ASR文本、LLM部分文本 ========
@app.websocket("/talk/ws")
async def talk_ws(ws: WebSocket):
    """
    - 客户端连接后，先发 {"type":"start","user_id":"xxx"}，之后源源不断发二进制 PCM16（16k mono）
    - 停止说话发 {"type":"stop"}，服务端发送 is_speaking=False，等待 FunASR 返回 final
    - 服务端在过程中向客户端推送：
        {"type":"asr_partial","text":"..."} / {"type":"asr_final","text":"..."}
      （llm_partial 在 /chat/ask_tts_stream 中也会通过此 WS 推回前端）
    """
    await ws.accept()
    user_id = None
    _asr = None  # FunASR WS
    ssl_ctx = None

    async def asr_reader():
        """
        后台协程：从 FunASR 接收识别结果并转发到前端。
        当 _TTS_ACTIVE[user_id] > 0 时，抑制发送 asr_final 事件（终止
        标志），避免流式回答期间的语音识别被当作新一轮输入。
        """
        nonlocal _asr
        try:
            while True:
                msg = await _asr.recv()
                try:
                    data = json.loads(msg)
                except Exception:
                    continue
                # 文本内容
                text = data.get("text", "")
                if text:
                    try:
                        await ws.send_text(json.dumps({"type": "asr_partial", "text": text}))
                    except Exception:
                        pass
                # 如果是最终结果，根据 TTS 活动状态决定是否转发
                if data.get("is_final", False):
                    try:
                        # 如果当前有活动的 TTS 流，则不要发送最终结果
                        # user_id 在 talk_ws 外层作用域
                        if _TTS_ACTIVE.get(user_id or "", 0) > 0:
                            continue
                        await ws.send_text(json.dumps({"type": "asr_final", "text": text}))
                    except Exception:
                        pass
        except Exception:
            pass

    try:
        while True:
            try:
                data = await ws.receive()
            except WebSocketDisconnect:
                break

            if data["type"] != "websocket.receive":
                continue

            if (b := data.get("bytes")) is not None:
                # 把 PCM16 直接喂给 FunASR
                if _asr:
                    await _asr.send(b)
                continue

            t = data.get("text")
            if not t:
                continue
            try:
                obj = json.loads(t)
            except Exception:
                continue

            typ = obj.get("type")
            if typ == "start":
                user_id = obj.get("user_id") or f"u-{uuid.uuid4().hex[:8]}"
                # 注册 WS 到 _WS 映射（可能已有其他连接）
                lst = _WS.get(user_id)
                if lst:
                    lst.append(ws)
                else:
                    _WS[user_id] = [ws]
                # 建立到 FunASR 的 WS 连接
                if FUNASR_WS_URL.startswith("wss://"):
                    ssl_ctx = ssl.SSLContext();
                    ssl_ctx.check_hostname = False;
                    ssl_ctx.verify_mode = ssl.CERT_NONE
                _asr = await websockets.connect(FUNASR_WS_URL, subprotocols=["binary"], ping_interval=None, ssl=ssl_ctx)
                # 发送 config（在线/离线都可工作；这里沿用离线参数组）
                first_msg = {
                    "mode": "offline",
                    "chunk_size": CHUNK_SIZE,
                    "chunk_interval": CHUNK_INTERVAL,
                    "encoder_chunk_look_back": ENC_CHUNK_LOOK_BACK,
                    "decoder_chunk_look_back": DEC_CHUNK_LOOK_BACK,
                    "audio_fs": 16000,
                    "wav_name": "mic",
                    "wav_format": "pcm",
                    "is_speaking": True,
                    "hotwords": "",
                    "itn": USE_ITN,
                }
                await _asr.send(json.dumps(first_msg))
                # 起一个后台读协程
                asyncio.create_task(asr_reader())

            elif typ == "stop":
                # 触发端点
                if _asr:
                    try:
                        await _asr.send(json.dumps({"is_speaking": False}))
                    except Exception:
                        pass

            elif typ == "interrupt":
                # 给前端一个回执（前端会自己 abort HTTP TTS 流）
                await ws.send_text(json.dumps({"type": "interrupted"}))

    finally:
        # 连接关闭：从 _WS 中移除此 ws
        try:
            if user_id:
                lst = _WS.get(user_id)
                if lst:
                    try:
                        lst.remove(ws)
                    except ValueError:
                        pass
                    if not lst:
                        _WS.pop(user_id, None)
        except Exception:
            pass


# ======== 新增：WS /chat/ws 用于推送 LLM 文本（文本聊天也适用） ========
@app.websocket("/chat/ws")
async def chat_msg_ws(ws: WebSocket):
    """
    前端可在文本模式下连接此 WS，用于接收 llm_partial 事件。
    客户端需先发送 {"type":"start","user_id":"..."} 注册标识。
    发送 {"type":"interrupt"} 可提示后端中止（效果等同于 talk/ws）。
    """
    await ws.accept()
    user_id = None
    try:
        while True:
            try:
                data = await ws.receive()
            except WebSocketDisconnect:
                break
            if data["type"] != "websocket.receive":
                continue
            text = data.get("text")
            if not text:
                continue
            try:
                obj = json.loads(text)
            except Exception:
                continue
            typ = obj.get("type")
            if typ == "start":
                user_id = obj.get("user_id") or f"u-{uuid.uuid4().hex[:8]}"
                # 注册 WS 到 _WS 映射
                lst = _WS.get(user_id)
                if lst:
                    lst.append(ws)
                else:
                    _WS[user_id] = [ws]
            elif typ == "interrupt":
                # 给前端一个确认
                try:
                    await ws.send_text(json.dumps({"type": "interrupted"}))
                except Exception:
                    pass
    finally:
        # 关闭连接，移除 ws；/chat/ws 不涉及 _asr
        try:
            if user_id:
                lst = _WS.get(user_id)
                if lst:
                    try:
                        lst.remove(ws)
                    except ValueError:
                        pass
                    if not lst:
                        _WS.pop(user_id, None)
        except Exception:
            pass
        # 仅关闭自身 WebSocket
        try:
            await ws.close()
        except Exception:
            pass
# ================== 入口提示 ==================
# 启动命令（示例）：
# uvicorn serve05:app --host 0.0.0.0 --port 7001 --reload
