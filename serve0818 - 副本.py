# Dify + Funasr + TTS
# -*- coding: utf-8 -*-
"""
FastAPI 閺堝秴濮熼敍娆秛nASR + CosyVoice

娑撴槒顩﹂悧瑙勨偓褌绗屾穱顔碱槻閿?
- 婢跺秶鏁?HTTP keep-alive 閹镐椒绠欐潻鐐村复閿涘湑osyVoice 缁旑垽绱?
- 閸欏倽鈧啴鐓舵０鎴濆敶鐎涙绱︾€?+ 閸氼垰濮╂０鍕鏉炴枻绱欓柆鍨帳閸欏秴顦茬壕浣烘磸鐠囦紮绱?
- 閹稿鐖堕悽銊︾垼閻愮懓鍨忛崣銉礄娑撳秴鍟€閹搭亝鏌囨＃鏍у綖閿?
- 閺傛澘顤冮垾婊勫瘻閸欍儱鎶氶崠鏍ㄧウ閳ユ繐绱欐妯款吇 /synthesize_stream?framed=1閿涘绱伴柅鎰綖閸氬牊鍨氶妴浣硅窗閸忋儲璐伴崙鎭掆偓渚€鈧劕褰為幒銊┾偓渚婄礉閸撳秶顏い鍝勭碍閹绢厽鏂?
- 娣囨繄鏆€閸樼喎顫愭潻鐐电敾 PCM 濞翠礁鍚嬬€圭櫢绱?synthesize_stream?framed=0閿?
- /clone_stream 娴ｆ粈璐熼崗鐓庮啇缁旑垳鍋ｆ穱婵堟殌閿涘苯鑻熼弨顖涘瘮 framed=1/0
- 閸欍儴绔熼悾灞捐窗閸忋儲璐伴崙鐚寸礉闁灝鍘ら垾婊勭矙濠?閻㈠灚绁︽竟鎵斥偓?
- 妫ｆ牕褰炴０鍕梾娑撳秵褰侀崜宥呭彠闂傤叏绱濋柆鍨帳閳ユ粓顩婚崣銉潶閸氱偐鈧?
- FunASR 鐠囧棗鍩嗛敍鍫濆讲闁绱濋張顏堝帳缂冾喗妞傜捄瀹犵箖閿?
- 鐠囩鐦芥禍铏诡吀閻炲棙甯撮崣?/speakers閿涘牆鍨悰?鐠囪鍟?濞夈劌鍞?閸掔娀娅庨敍?
- 闂堟瑦鈧浇绁┃?/static 娑?/health 閸嬨儱鎮嶅Λ鈧弻?

鏉╂劘顢戦敍?
  uvicorn serve03:app --host 0.0.0.0 --port 7000 --reload
"""

import os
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

# ================== 闁板秶鐤嗛敍鍫濆讲閻劎骞嗘晶鍐ㄥ綁闁插繗顩惄鏍电礆 ==================
# FUNASR_WS_URL = os.getenv("FUNASR_WS_URL", "wss://dfd6fe288f82.ngrok-free.app")  # 娓氬顩?wss://xxx.ngrok-free.app
FUNASR_WS_URL = os.getenv("FUNASR_WS_URL", "wss://47.99.87.94:10095/")  # 娓氬顩?wss://xxx.ngrok-free.app
#COSYVOICE_URL = os.getenv("COSYVOICE_URL", "http://47.99.87.94:50000/inference_zero_shot")
COSYVOICE_URL = os.getenv("COSYVOICE_URL", "http://127.0.0.1:50000/inference_zero_shot")
# COSYVOICE_URL = os.getenv("COSYVOICE_URL", "https://0e8bcd620a79.ngrok-free.app/inference_zero_shot")
COSYVOICE_OUT_SR = int(os.getenv("COSYVOICE_OUT_SR", "24000"))
PRINT_DEBUG = os.getenv("PRINT_DEBUG", "1") == "1"

# 婢х偛銇囧ù浣哥础閸掑棛澧栨径褍鐨禒銉﹀絹閸?CosyVoice 鏉堟挸鍤柅鐔峰閵嗗倿绮拋?1024 鐎涙濡潏鍐ㄧ毈閿?
# 閸欘垱鐗撮幑顔剧秹缂佹粌鎷扮粩顖滃仯閹嗗厴鐠嬪啳濡妴鍌涙暭娑?2048 鐎涙濡崣顖氬櫤鐏?HTTP 鏉╊厺鍞▎鈩冩殶閿涘苯濮炶箛顐ｆ尡閺€淇扁偓?
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", "2048"))

# 閸︺劍绁﹀蹇旀尡閺€鎯х暚閹存劕鎮楁禒宥夋付瀵ゆ儼绻滄稉鈧▓鍨闂傚瓨澧犻崗浣筋啅閹恒儲鏁规稉瀣╃鏉烆喛顕㈤棅瀹犵翻閸忋儻绱欑粔鎺炵礆閵?
# FunASR 鐠囧棗鍩嗛張澶夌鐎规艾娆㈡潻鐕傜礉鐎佃壈鍤ч張鈧崥搴濈娑擃亜銇囧Ο鈥崇€烽弬鍥ㄦ拱 token 娑撳骸鎮庨幋鎰扮叾妫版垶鎸遍弨鍙ョ闂傛潙鐡ㄩ崷?
# 1~2 缁夋帞娈戦梻鎾閵嗗倽瀚㈢粩瀣祮閸欐牗绉风仦蹇氭杸閸欘垵鍏樼€佃壈鍤х拠鍡楀焼缂佹挻鐏夌悮顐㈢秼娴ｆ粍鏌婇惃鍕翻閸忋儯鈧倸娲滃銈忕礉閻劍鍩涢崣顖炩偓?
# 鏉╁洨骞嗘晶鍐ㄥ綁闁?POST_STREAM_DELAY_S 閼奉亜鐣炬稊澶嬵劃缂傛挸鍟块弮鍫曟？閿涘牓绮拋銈勮礋 1.5 缁夋帪绱氶妴?
POST_STREAM_DELAY_S = float(os.getenv("POST_STREAM_DELAY_S", "6.18"))

# 濮ｅ繐褰炲ǎ鈥冲弳濞ｂ€冲毉閿涘牊顕犵粔鎺炵礆閿涘苯閽╁鎴ｇ珶閻ｅ矉绱濋崢濠氭珟閳ユ粎鏁稿ù浣革紣閳?
FADE_MS = int(os.getenv("FADE_MS", "5"))
# 娴犲懎婀垾婊嗙箾缂侇厽绁?legacy 濡€崇础閳ユ繀绗呮担璺ㄦ暏閻ㄥ嫭顔岄梻鏉戠暓閹躲倝娼ら棅绛圭礄濮ｎ偆顫楅敍澶涚礉鐢冨濡€崇础娑撳秹娓剁憰?
GUARD_SIL_MS = int(os.getenv("GUARD_SIL_MS", "0"))

# 娣囨繃妞块柊宥囩枂閿涘牆褰查柅澶涚礆
WARM_KEEPALIVE = os.getenv("WARM_KEEPALIVE", "0") == "1"
KEEPALIVE_SECS = int(os.getenv("KEEPALIVE_SECS", "60"))
WARMUP_TEXT = os.getenv("WARMUP_TEXT", "hi")
WARMUP_SPK_ID = os.getenv("WARMUP_SPK_ID", "")

# 鐠囩鐦芥禍铏规窗瑜?
SPEAKER_DIR = os.getenv("SPEAKER_DIR", os.path.abspath("data/speakers"))
os.makedirs(SPEAKER_DIR, exist_ok=True)

# dify 閸欏倹鏆?
DIFY_BASE = os.getenv("DIFY_BASE", "http://47.99.87.94:8188").rstrip("/")
# DIFY_KEY = os.getenv("DIFY_KEY", "app-QNreoFnMQd0aUMrydTHZEPeF")
DIFY_KEY = os.getenv("DIFY_KEY", "app-v537vvHuHItffkP5jX61Z8CP")

# ---------------------------------------------------------------------------
# 妫版繂顦婚惃?Dify 闁板秶鐤嗛敍鍫ユ▎婵夌偛绱￠懕濠傘亯閹恒儱褰涢敍?
#
# 閸︺劍娓堕崚婵堟畱 serve05 娑擃厼褰х€圭偟骞囨禍鍡樼ウ瀵?SSE 閺傜懓绱℃稉?TTS 閻ㄥ嫭藟閹恒儻绱濋張顒侇偧閺佹潙鎮庡鏇炲弳
# app_voice_dify 閻ㄥ嫬濮涢懗鏂ょ礉闂団偓鐟曚焦鏁幐渚€妯嗘繅鐐茬础閺傚洦婀版潻鏂挎礀閻ㄥ嫯浜版径鈺傚复閸欙絼浜掗崣濠勬祲閸忓啿浼愰崗宄板毐
# 閺佽埇鈧倷绗呴棃銏㈡畱闁板秶鐤嗘稉?app_voice_dify 娣囨繃瀵旀稉鈧懛杈剧礉閸忔湹鑵?DIFY_USER_ID 閻劋绨?
# 閸栧搫鍨庨弶銉ㄥ殰娑撳秴鎮撳ù蹇氼潔閸ｃ劎娈戦悽銊﹀煕閿涘瓕IFY_INSECURE 閹貉冨煑閺勵垰鎯佺捄瀹犵箖 https 鐠囦椒鍔熼弽锟犵崣閵?
DIFY_API_BASE = os.getenv("DIFY_API_BASE", DIFY_BASE).rstrip("/")
DIFY_API_KEY = os.getenv("DIFY_API_KEY", DIFY_KEY)
DIFY_USER_ID = os.getenv("DIFY_USER_ID", "web-user-1")
# 閸︺劍鐓囨禍娑欑ゴ鐠囨洜骞嗘晶鍐х瑓闂団偓鐟曚礁鎷烽悾?SSL 閺嶏繝鐛欓敍灞藉讲鐠佸墽鐤嗘稉?1
DIFY_INSECURE = os.getenv("DIFY_INSECURE", "0") == "1"

def _dify_join_url(base: str, *parts: str) -> str:
    """
    閹峰吋甯?URL閿涘奔绻氱拠浣稿涧閺堝宕熸稉顏呮灘閺夌姴鍨庨梾鏂烩偓?
    """
    s = base.rstrip("/")
    for p in parts:
        s += "/" + p.strip("/")
    return s

def _dify_normalize_base(base: str) -> str:
    """
    鐟欏嫭鏆?Dify 閺嶇懓婀撮崸鈧敍宀€鈥樻穱婵呬簰 /v1 缂佹挸鐔妴?

    - 婵″倹鐏夌紒鎾崇啲閺?/api閿涘苯鍨弴鎸庡床娑?/v1
    - 婵″倹鐏夊▽鈩冩箒鐏忔儳鍙嶉敍灞藉灟鐞涖儰绗?/v1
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
    鐏忎浇顥?requests 鐠嬪啰鏁ら敍宀冪箲閸ョ偟濮搁幀浣虹垳閵嗕焦鏋冮張顑夸簰閸欏﹨袙閺嬫劕鎮楅惃?json閵嗗倸鍤悳鏉跨磽鐢憡妞傞幎?HTTPException閵?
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
    鐠嬪啰鏁?Dify 閻ㄥ嫰妯嗘繅鐐茨佸蹇ョ礄blocking閿涘甯撮崣锝忕礉鏉╂柨娲栫€瑰本鏆ｉ崶鐐电摕閵嗗倹顒濋崙鑺ユ殶娑?app_voice_dify
    娑擃厾娈?_call_dify 缁涘鐜妴?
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

# ================== 閺冦儱绻?==================
logger = logging.getLogger("serve")
logging.basicConfig(
    level=logging.DEBUG if PRINT_DEBUG else logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

# 缁犫偓閸楁洖鍞寸€涙ü绱扮拠婵撶窗 user_id -> {"system_prompt": str, "conversation_id": str|None}
_SESS: Dict[str, Dict[str, Any]] = {}
# 閸︺劎鍤?WS閿?user_id -> 閸掓銆僛WebSocket]閿涘牊濡?llm_partial / asr_partial 閹恒劎绮伴崜宥囶伂閿?
_WS: Dict[str, List[WebSocket]] = {}
# 瑜版挸澧犲В蹇庨嚋閻劍鍩涘锝呮躬鏉╂稖顢戦惃?TTS 濞翠礁绱￠崥鍫熷灇閺佷即鍣洪敍宀€鏁ゆ禍搴℃躬 ASR 鐏炲倽绻冨銈嗙ウ瀵繐娲栫粵鏃囩箖缁嬪鑵戦崙铏瑰箛閻?asr_final 娴滃娆㈤妴?
# 瑜?_TTS_ACTIVE[user_id] > 0 閺冭绱漷alk_ws 娑撳秳绱伴崥鎴濆缁旑垵娴嗛崣?asr_final閿涘矂浼╅崗宥呫亣濡€崇€烽崶鐐电摕鐞氼偉顕ゆ担婊€璐熼弬鎵畱鏉堟挸鍙嗛妴?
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
    娴?SSE 瑜般垹绱″ù浣哥础鐠囪褰?Dify token閵嗗倷绗夐崥宀€澧楅張顒€鐡у▓鍏哥瑝閸氬矉绱濇潻娆撳櫡閸嬫矮绨￠崗鐓庮啇閿?

    - 娴兼ê鍘涚拠璇插絿 obj["answer"], 閸忚埖顐?obj["data"]["content"], 閸愬秴鍙惧▎?obj["token"]
    - 婵″倹鐏夌敮锔芥箒 conversation_id 鐎涙顔岄崚娆忔礀娴?'conv' 娴滃娆?

    娴ｈ法鏁ょ紒鐔剁閻?DIFY_API_BASE/DIFY_API_KEY 鏉╂稖顢戠拠閿嬬湴閿涘奔浜掓笟鎸庢暜閹镐浇鍤滅€规矮绠?prompt 閸欐﹢鍣洪妴?
    """
    # 韫囧懓顩﹂柊宥囩枂濡偓閺?
    if not DIFY_API_BASE or not DIFY_API_KEY:
        raise RuntimeError("DIFY_API_BASE / DIFY_API_KEY 閺堫亪鍘ょ純?)

    base_v1 = _dify_normalize_base(DIFY_API_BASE)
    # 閹稿銆庢惔蹇撶毦鐠?chat-messages 閸?completion-messages 娑撱倓閲?endpoint
    endpoints = ["chat-messages", "completion-messages"]
    # 閺嬪嫬缂撶拠閿嬬湴 payload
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
                # 鐎甸€涚艾 404 閹?405 閿涘苯鐨剧拠鏇氱瑓娑撯偓娑?endpoint
                if r.status_code in (404, 405):
                    continue
                # 閸忔湹绮棃?2xx 閻╁瓨甯撮幎銉╂晩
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
                # 缂佹挻娼ù浣哥础閸氬氦绻戦崶?
                return
        except requests.RequestException:
            continue
    # 婵″倹鐏夐幍鈧張?endpoint 闁棄銇戠拹?
    raise RuntimeError("Cannot reach Dify streaming API")


# 閸欍儳绱﹂崘璇х窗閹?token 濞翠焦鐪归懕姘灇閳ユ粌鐣弫鏉戝綖閳ユ繐绱濋柆鍥у煂瀵儤鐖ｉ悙鐧哥礄閸欘垶鈧鎬ラ弽鍥╁仯閿涘姘?flush
SENT_STRONG = "閿?閵嗕緤绱?閿?閵嗗偊绱掗敍??"
SENT_WEAK = "閿?閵嗕緤绱?閿?"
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
            # 閻婀亸?3 娑擃亜鐡х粭锔芥Ц閸氾箑鎯堥弽鍥╁仯閿涘矁袝閸欐垵鍨忛崣?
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


# ================== HTTP 閹镐椒绠欐潻鐐村复閿涘湑osyVoice閿?==================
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

# ================== FastAPI 鎼存梻鏁?==================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(BASE_DIR, "static")
DATA_DIR = os.path.join(BASE_DIR, "data")
DEFAULT_INDEX_HTML = os.path.join(BASE_DIR, "web.html")

# ================== 缁屾椽妫?闂婃娊顣堕悽鐔稿灇娴狅絿鎮婇柊宥囩枂 ==================
HUNYUAN_WORLD_BASE = os.getenv("HUNYUAN_WORLD_BASE", "http://192.168.8.203:8001").rstrip("/")
MODEL3D_BASE = os.getenv("MODEL3D_BASE", "https://3d.app.xdo.icu:443").rstrip("/")
GENERATED_DIR = os.getenv("GENERATED_DIR", os.path.join(DATA_DIR, "generated"))
SPACE_DOWNLOAD_DIR = os.path.join(GENERATED_DIR, "space")
AUDIO_DOWNLOAD_DIR = os.path.join(GENERATED_DIR, "audio")
MODEL3D_DOWNLOAD_DIR = os.path.join(GENERATED_DIR, "model3d")
os.makedirs(SPACE_DOWNLOAD_DIR, exist_ok=True)
os.makedirs(AUDIO_DOWNLOAD_DIR, exist_ok=True)
os.makedirs(MODEL3D_DOWNLOAD_DIR, exist_ok=True)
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


# --- 閻㈢喍楠囩痪褍鐔€绾偓闁村瓨娼堥柊宥囩枂 ---
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="login")
# 濡剝瀚欓弫鐗堝祦鎼存挸鐡ㄩ弨?Token閿涘瞼鏁撴禍褏骞嗘晶鍐ㄧ紦鐠侇喚鏁?Redis
ACTIVE_TOKENS = set() 

# 缁犫偓閸楁洜娈戠拹锕€褰跨€靛棛鐖滈柊宥囩枂閿涘牆鎮楃紒顓炲讲缁夎鍙嗛悳顖氼暔閸欐﹢鍣洪幋鏍ㄦ殶閹诡喖绨遍敍?
ADMIN_USER = os.getenv("ADMIN_USER", "admin")
ADMIN_PWD = os.getenv("ADMIN_PWD", "123456")

class LoginRequest(BaseModel):
    username: str
    password: str

@app.post("/login")
def login_endpoint(req: LoginRequest):
    """閻喎鐤勯惃鍕瑜版洘甯撮崣锝忕礉缁涙儳褰?Token"""
    if req.username == ADMIN_USER and req.password == ADMIN_PWD:
        # 閻㈢喐鍨氭稉鈧稉?32 娴ｅ秶娈戠€瑰鍙?Token
        token = secrets.token_hex(16)
        ACTIVE_TOKENS.add(token)
        return {"code": 200, "token": token, "msg": "閻ц缍嶉幋鎰"}
    raise HTTPException(status_code=401, detail="鐠愶箑褰块幋鏍х槕閻線鏁婄拠?)

async def verify_token(token: str = Depends(oauth2_scheme)):
    """娓氭繆绂嗗▔銊ュ弳閿涙氨鏁ゆ禍搴濈箽閹躲倕鍙炬禒鏍熅閻?""
    if token not in ACTIVE_TOKENS:
        raise HTTPException(status_code=401, detail="閺冪姵鏅ラ幋鏍箖閺堢喓娈?Token")
    return token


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
    if not final_token or final_token not in ACTIVE_TOKENS:
        raise HTTPException(status_code=401, detail="閺冪姵鏅ラ幋鏍箖閺堢喓娈?Token")
    return final_token



# 閹绘劒绶甸弽纭呯熅閻㈡唻绱濇导妯哄帥鏉╂柨娲?static/index.html閿涘苯鍙惧▎鈥虫礀闁偓閸掗绮ㄦ惔鎾寸壌閻╊喖缍?web.html
@app.get("/")
def root_index():
    """鏉╂柨娲栭崜宥囶伂妞ょ敻娼伴妴?""
    index_path = os.path.join(STATIC_DIR, "index.html")
    if os.path.exists(index_path):
        return FileResponse(index_path)
    if os.path.exists(DEFAULT_INDEX_HTML):
        return FileResponse(DEFAULT_INDEX_HTML)
    return Response(content="<h1>Welcome</h1><p>閸撳秶顏い鐢告桨娑撳秴鐡ㄩ崷顭掔礉鐠囬攱顥呴弻銉╁劥缂冨眰鈧?/p>", media_type="text/html")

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

    # 閸忕厧顔愭稉鈧禍娑滅箼缁旑垯鎹㈤崝鈥冲涧缂佹瑤绨￠柅鏄忕帆 key閿涘奔绲鹃惇鐔风杽閸欘垯绗呮潪鑺ユ瀮娴犺泛鎮曢弰顖欑瑝閸氬瞼娈戦幆鍛枌閵?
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

    # 闂婃娊顣舵禒璇插閸忕厧顔愰敍姝渁ckground_music 鐟欏棔璐熸稉濠氱叾妫?music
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
    try:
        resp = requests.get(_proxy_join_url(HUNYUAN_WORLD_BASE, f"/tasks/{task_id}"), headers=_proxy_headers(), timeout=60)
    except requests.RequestException as e:
        local_task = _find_local_proxy_task(task_id)
        if local_task:
            return local_task
        raise HTTPException(status_code=502, detail=f"鏉╂粎顏禒璇插鏉╃偞甯存径杈Е: {e}")
    txt = resp.text or ""
    if not resp.ok:
        raise HTTPException(status_code=resp.status_code, detail=txt[:500] or f"閺屻儴顕楁潻婊咁伂娴犺濮熸径杈Е: {resp.status_code}")
    try:
        return resp.json()
    except Exception:
        raise HTTPException(status_code=502, detail=f"鏉╂粎顏禒璇插閻樿埖鈧椒绗夐弰顖氭値濞?JSON: {txt[:300]}")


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
        raise HTTPException(status_code=resp.status_code, detail=txt[:500] or f"鏉╂粎顏拠閿嬬湴婢惰精瑙? {resp.status_code}")
    try:
        data = resp.json()
    except Exception:
        raise HTTPException(status_code=502, detail=f"鏉╂粎顏潻鏂挎礀娑撳秵妲搁崥鍫熺《 JSON: {txt[:300]}")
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
        raise HTTPException(status_code=resp.status_code, detail=txt[:500] or f"鏉╂粎顏稉濠佺炊婢惰精瑙? {resp.status_code}")
    try:
        payload = resp.json()
    except Exception:
        raise HTTPException(status_code=502, detail=f"鏉╂粎顏潻鏂挎礀娑撳秵妲搁崥鍫熺《 JSON: {txt[:300]}")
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


def _resolve_local_metadata_path(task_kind: str, task_id: str) -> str:
    base_dir = _base_dir_for_task_kind(task_kind)
    if not base_dir:
        return ""
    task_dir = os.path.join(base_dir, task_id)
    for name in ["metadata", "metadata.json"]:
        candidate = os.path.join(task_dir, name)
        if os.path.exists(candidate):
            return candidate
    return ""


def _load_local_metadata(task_kind: str, task_id: str) -> Dict[str, Any]:
    meta_path = _resolve_local_metadata_path(task_kind, task_id)
    if not meta_path:
        return {}
    try:
        with open(meta_path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        logger.warning(f"[local-task] failed to read metadata kind={task_kind} task={task_id}: {e}")
        return {}


def _build_local_proxy_task(task_kind: str, task_id: str) -> Dict[str, Any]:
    base_dir = _base_dir_for_task_kind(task_kind)
    if not base_dir:
        raise HTTPException(status_code=404, detail="unknown task kind")

    task_dir = os.path.join(base_dir, task_id)
    if not os.path.isdir(task_dir):
        raise HTTPException(status_code=404, detail="local task not found")

    meta = _load_local_metadata(task_kind, task_id)
    local_files: Dict[str, Any] = {}
    output_files = dict(meta.get("output_files") or {})

    metadata_path = _resolve_local_metadata_path(task_kind, task_id)
    if metadata_path:
        meta_info = _local_download_info(task_kind, task_id, os.path.basename(metadata_path))
        if meta_info:
            local_files["metadata"] = meta_info

    filenames = []
    for entry in os.scandir(task_dir):
        if not entry.is_file():
            continue
        if entry.name in ["metadata", "metadata.json"]:
            continue
        filenames.append(entry.name)
    filenames.sort()

    if task_kind == "audio":
        audio_name = None
        scene_name = str(meta.get("scene_name") or "").strip()
        preferred = [scene_name, f"{scene_name}.wav", f"{scene_name}.mp3", f"{scene_name}.flac"] if scene_name else []
        for name in preferred:
            if name in filenames:
                audio_name = name
                break
        if not audio_name and filenames:
            audio_name = filenames[0]
        if audio_name:
            info = _local_download_info(task_kind, task_id, audio_name)
            if info:
                local_files["music"] = info
                local_files["background_music"] = dict(info)
                output_files.setdefault("music", {"filename": info["filename"], "download_url": info["download_url"]})
                output_files.setdefault("background_music", {"filename": info["filename"], "download_url": info["download_url"]})

    elif task_kind == "space":
        ply_files = [name for name in filenames if name.lower().endswith(".ply")]
        image_files = [name for name in filenames if name.lower().endswith((".png", ".jpg", ".jpeg", ".webp"))]
        if ply_files:
            mesh0 = _local_download_info(task_kind, task_id, ply_files[0])
            if mesh0:
                local_files["mesh0"] = mesh0
                output_files.setdefault("mesh0", {"filename": mesh0["filename"], "download_url": mesh0["download_url"]})
        if len(ply_files) > 1:
            mesh1 = _local_download_info(task_kind, task_id, ply_files[1])
            if mesh1:
                local_files["mesh1"] = mesh1
                output_files.setdefault("mesh1", {"filename": mesh1["filename"], "download_url": mesh1["download_url"]})
        if image_files:
            pano = _local_download_info(task_kind, task_id, image_files[0])
            if pano:
                local_files["panorama"] = pano
                output_files.setdefault("panorama", {"filename": pano["filename"], "download_url": pano["download_url"]})

    has_payload = any(key != "metadata" for key in local_files.keys())
    status = str(meta.get("status") or "").lower()
    if has_payload:
        status = "completed"
    elif not status:
        status = "unknown"

    return {
        "task_id": task_id,
        "task_kind": task_kind,
        "scene_name": meta.get("scene_name") or task_id,
        "world_prompt": meta.get("world_prompt") or "",
        "music_prompt": meta.get("music_prompt") or "",
        "status": status,
        "progress": 100 if has_payload else meta.get("progress", 0),
        "message": meta.get("message") or ("local files ready" if has_payload else ""),
        "created_at": meta.get("created_at") or "",
        "updated_at": meta.get("updated_at") or "",
        "params": meta.get("params") or {},
        "output_files": output_files,
        "local_files": local_files,
        "auto_downloaded": has_payload,
        "proxy_poll_url": f"/proxy/tasks/{task_id}",
    }


def _list_local_proxy_tasks() -> List[Dict[str, Any]]:
    items: List[Dict[str, Any]] = []
    for task_kind in ["audio", "space"]:
        base_dir = _base_dir_for_task_kind(task_kind)
        if not base_dir or not os.path.isdir(base_dir):
            continue
        for entry in os.scandir(base_dir):
            if not entry.is_dir():
                continue
            try:
                task = _build_local_proxy_task(task_kind, entry.name)
                if not any(key != "metadata" for key in (task.get("local_files") or {}).keys()):
                    continue
                task["_sort_ts"] = entry.stat().st_mtime
                items.append(task)
            except Exception as e:
                logger.warning(f"[local-task] skip kind={task_kind} task={entry.name}: {e}")
    items.sort(key=lambda x: x.get("_sort_ts", 0), reverse=True)
    for item in items:
        item.pop("_sort_ts", None)
    return items


def _find_local_proxy_task(task_id: str) -> Optional[Dict[str, Any]]:
    for task_kind in ["audio", "space"]:
        base_dir = _base_dir_for_task_kind(task_kind)
        if not base_dir:
            continue
        if os.path.isdir(os.path.join(base_dir, task_id)):
            try:
                return _build_local_proxy_task(task_kind, task_id)
            except Exception as e:
                logger.warning(f"[local-task] load failed kind={task_kind} task={task_id}: {e}")
    return None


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
    try:
        resp = requests.get(
            _proxy_join_url(HUNYUAN_WORLD_BASE, f"/tasks?limit={limit}&offset={offset}"),
            headers=_proxy_headers(),
            timeout=60,
        )
    except requests.RequestException as e:
        local_items = _list_local_proxy_tasks()
        return {
            "tasks": local_items[offset: offset + limit],
            "total": len(local_items),
            "limit": limit,
            "offset": offset,
            "source": "local_fallback",
            "detail": f"杩滅浠诲姟鍒楄〃杩炴帴澶辫触锛屽凡鍥為€€鏈湴鍘嗗彶: {e}",
        }
    txt = resp.text or ""
    if not resp.ok:
        raise HTTPException(status_code=resp.status_code, detail=txt[:500] or f"鏉╂粎顏禒璇插閸掓銆冮懢宄板絿婢惰精瑙? {resp.status_code}")
    try:
        data = resp.json()
    except Exception:
        raise HTTPException(status_code=502, detail=f"鏉╂粎顏禒璇插閸掓銆冩稉宥嗘Ц閸氬牊纭?JSON: {txt[:300]}")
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
    base_dir = SPACE_DOWNLOAD_DIR if task_kind == "space" else AUDIO_DOWNLOAD_DIR if task_kind == "audio" else MODEL3D_DOWNLOAD_DIR if task_kind == "model3d" else None
    if not base_dir:
        raise HTTPException(status_code=404, detail="閺堫亞鐓℃稉瀣祰缁鐎?)
    safe_name = os.path.basename(filename)
    file_path = os.path.abspath(os.path.join(base_dir, task_id, safe_name))
    task_root = os.path.abspath(os.path.join(base_dir, task_id))
    if not file_path.startswith(task_root):
        raise HTTPException(status_code=400, detail="闂堢偞纭堕弬鍥︽鐠侯垰绶?)
    if not os.path.exists(file_path):
        raise HTTPException(status_code=404, detail="閺傚洣娆㈡稉宥呯摠閸?)
    media_type, _ = mimetypes.guess_type(file_path)
    return FileResponse(file_path, media_type=media_type or "application/octet-stream", filename=safe_name)


# ---------------------------------------------------------------------------
# 妫版繂顦婚惃鍕喊婢垛晜甯撮崣锝忕窗闂冭顢ｅ蹇旀瀮閺堫剝绻戦崶?
#
# 娑撹桨绨℃穱婵囧瘮娑?app_voice_dify 閻ㄥ嫬鍚嬬€硅鈧嶇礉鏉╂瑩鍣烽弬鏉款杻娴?/chat/send 閸?/chat/params
# 娑撱倓閲滅粩顖滃仯閵?chat/send 閻劋绨崥?Dify 閸欐垿鈧椒绔村▎鈥崇暚閺佸娈戦悽銊﹀煕濞戝牊浼呴敍灞借嫙缁涘绶熼弫?
# 娑擃亜娲栨径宥堢箲閸ョ偑鈧?chat/params 閻劋绨拫鍐槸閿涘本鐓￠惇瀣瘹鐎?app_id 閻ㄥ嫬寮弫鑸偓?

@app.get("/chat/params")
def chat_params(app_id: Optional[str] = Query(None, description="鐟曞棛娲?DIFY_APP_ID")):
    """鐠嬪啳鐦悽顭掔窗閹峰褰?Dify 鎼存梻鏁ら崣鍌涙殶閿涘瞼鈥樼拋銈嗘Ц閸氾箑鐡ㄩ崷?prompt 閸欐﹢鍣洪妴?""
    # 濮濄倖甯撮崣锝勫瘜鐟曚胶鏁ゆ禍搴ｂ€樼拋?Dify 鎼存梻鏁ょ拋鍓х枂娑擃厽妲搁崥锔芥箒 prompt 閸欐﹢鍣洪妴?
    # 閼汇儲婀柊宥囩枂 DIFY_API_BASE 閹?DIFY_API_KEY閿涘矁绻戦崶鐐垫祲鎼存棃鏁婄拠顖樷偓?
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
            "message": "娴犲绮涙稉鈧稉瀣╃稑閼奉亜绻?,
            "system_prompt": "娴ｇ姵妲哥亸蹇曠法閿涘奔绮栭獮缈犵癌閸椾礁鐬鹃妴?,
            "conversation_id": None,
            "user_id": "web-user-1"
        })
):
    """
    閸?Dify 閸欐垿鈧線妯嗘繅鐐茬础濞戝牊浼呴敍宀€娲块幒銉ㄧ箲閸ョ偛鐣弫鏉戞礀缁涙柣鈧倽顕氶幒銉ュ經缁涘鐜禍?app_voice_dify 娑?
    閻?/chat/send閵?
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



# ================== 闂婃娊顣跺銉ュ徔 ==================
def _ffmpeg(cmd: List[str]):
    subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def ffmpeg_to_wav16(input_path: str) -> str:
    """娴犺缍嶆潏鎾冲弳鏉烆兛璐?16k 閸楁洖锛愰柆?PCM16 WAV"""
    out = os.path.join(tempfile.gettempdir(), f"{uuid.uuid4().hex}_16k.wav")
    _ffmpeg(["ffmpeg", "-y", "-i", input_path, "-ac", "1", "-ar", "16000", "-f", "wav", out])
    return out


def ensure_wav_16k_mono_pcm16(input_path: str) -> str:
    """鐏忎粙鍣洪悽?torchaudio閿涘苯銇戠拹銉ュ灟閻?ffmpeg"""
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
            logger.warning(f"[audio] torchaudio 婢惰精瑙﹂敍宀€鏁?ffmpeg閿涙e}")
    return ffmpeg_to_wav16(input_path)


def need_ffmpeg(filename: str, content_type: Optional[str]) -> bool:
    """閸掋倖鏌囬弰顖氭儊閸欘垵鍏樻稉鍝勵啇閸?閸樺缂夐弽鐓庣础閿涘矂娓剁挧?ffmpeg"""
    ext = (os.path.splitext(filename)[1] or "").lower()
    ct = (content_type or "").lower()
    return ext in [".webm", ".mp4", ".m4a", ".ogg", ".oga", ".mov"] or any(
        k in ct for k in ["webm", "ogg", "mp4", "aac"]
    )


# ================== 鐠囩鐦芥禍鍝勫帗閺佺増宓?+ 缂傛挸鐡?==================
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
        raise HTTPException(status_code=404, detail="spk_id 娑撳秴鐡ㄩ崷?)
    refp = spk_wav_path(spk_id)
    if not os.path.exists(refp):
        raise HTTPException(status_code=404, detail="缂傚搫鐨崣鍌濃偓鍐叾妫?)
    with open(refp, "rb") as f:
        b = f.read()
    return b, meta


def _get_ref_cached(spk_id: str) -> Tuple[bytes, str, int]:
    """娴犲骸鍞寸€涙绱︾€涙ü鑵戠拠璇插絿閸欏倽鈧啴鐓舵０鎴濈摟閼哄偊绱遍懟銉ュ帗閺佺増宓侀弮鍫曟？閹村啿褰夐崠鏍у灟闁插秷娴?""
    with _REF_LOCK:
        ent = _REF_CACHE.get(spk_id)
        meta = load_json(spk_meta_path(spk_id), None)
        if not meta:
            raise HTTPException(status_code=404, detail="spk_id 娑撳秴鐡ㄩ崷?)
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
    """閸氼垰濮╂０鍕鏉炶棄鍑￠張澶庮嚛鐠囨繀姹夐崚鏉垮敶鐎涙绱︾€?""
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
            logger.warning(f"[preload] {sid} 婢惰精瑙﹂敍姝縠}")
    logger.info(f"[preload] 妫板嫬濮炴潪?{cnt} 娑擃亣顕╃拠婵呮眽")


_preload_existing_speakers()

# ================== 閸欍儱鐡欓崚鍥у瀻閿涘牆褰ч幐澶婄埗閻劍鐖ｉ悙鐧哥幢娑撳秵鍩呴弬顓㈩浕閸欍儻绱?==================
# 閳剁媴绱伴崷銊︽瀮娴犲爼銆婇柈銊╂鏉╂埊绱濋弴鎸庡床闁板秶鐤嗘稉搴㈩劀閸?
# 瀵搫褰炵拠浼欑窗閸欍儱褰?闂傤喖褰?閹扮喎寰嗛崣鍑ょ礄閹恒劏宕樻妯款吇閸欘亝瀵滅€瑰啩婊戦崚鍥ㄥ灇閳ユ粌鐣弫鏉戝綖閳ユ繐绱?
_SENT_STRONG = "閿?閵嗕緤绱?閿?閵嗗偊绱掗敍??"
# 瀵崬褰炵拠浼欑窗闁褰?妞ゅ灝褰?閸掑棗褰?閸愭帒褰块敍鍫濐洤闂団偓閺囨潙鎻╂＃鏍у瘶閿涘苯褰查幍鎾崇磻閿?
_SENT_WEAK = "閿?閵嗕緤绱?閿?"
# 閺勵垰鎯侀崥顖滄暏閳ユ粌鎬ラ崣銉嚢閳ユ繀绔寸挧宄板瀼閿?=閸忔娊妫撮敍灞藉涧閹稿宸遍崣銉嚢閿?=瀵偓閸氼垽绱濋柅妤€褰跨粵澶夌瘍閸掑浄绱?
SPLIT_USE_WEAK = os.getenv("SPLIT_USE_WEAK", "0") == "1"

# 闂嗚泛顔旈弬顓犲仯閿涙艾婀弽鍥╁仯娑斿鎮楅惄瀛樺复閸掑洤鍨庨敍灞肩瑝鐟曚焦鐪伴張澶屸敄閺?
_SENT_BOUNDARY = re.compile(
    rf"(?<=[{_SENT_STRONG}{_SENT_WEAK if SPLIT_USE_WEAK else ''}])"
)


def split_for_streaming(text: str) -> list[str]:
    """閹稿鐖ｉ悙鐟板瀼閸欍儻绱版妯款吇閸欘亝瀵滃鍝勫綖鐠囦紮绱遍棁鈧憰浣规纯缂佸棗褰茬拋鍓х枂 SPLIT_USE_WEAK=1"""
    t = (text or "").strip()
    if not t:
        return []
    # 閻╁瓨甯撮崷銊ㄧ珶閻ｅ苯鍨忛敍灞肩箽閻ｆ瑦鐖ｉ悙鐟板煂閸欍儱鐡欓柌宀嬬幢閸樼粯甯€缁岃桨瑕?
    parts = [s.strip() for s in _SENT_BOUNDARY.split(t) if s.strip()]
    return parts


# ================== FunASR 鐠囧棗鍩嗛敍鍫濆讲闁绱?==================
# 鐠囧瓨妲戦敍姘冲閺堫亪鍘ょ純?FUNASR_WS_URL閿涘苯鍨惄瀛樺复鏉╂柨娲栫粚鍝勭摟缁楋缚瑕嗛敍灞肩瑝瑜板崬鎼峰▔銊ュ斀濞翠胶鈻奸敍鍫濆帒鐠佸憡澧滄繅?prompt_text閿?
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
        logger.warning("[ASR] 鐠哄疇绻冪拠鍡楀焼閿涙UNASR_WS_URL 閺堫亪鍘ょ純?)
        return ""
    try:
        with open(wav16_pcm16_path, "rb") as f:
            wav_bytes = f.read()
        if len(wav_bytes) < 44:
            raise RuntimeError("閺冪姵鏅?WAV")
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
        logger.exception(f"[ASR] 婢惰精瑙﹂敍姝縠}")
        return ""


# ================== CosyVoice HTTP 鐠嬪啰鏁?+ 濞堝灚璐伴崗銉﹁窗閸?==================

# def _cosyvoice_post(prompt_wav: io.BufferedIOBase, tts_text: str, prompt_text: str, stream: bool):
#     """婢跺秶鏁ら崗銊ョ湰 COSY_SESSION 閸欐垼鎹ｇ拠閿嬬湴閵嗗倷绻氶幐?keep-alive閵?""
#     global _last_cosy_ts
    
#     # 閵嗘劖鐗宠箛鍐ф叏婢跺秲鈧垶鐎柅鐘恒€冮崡鏇炲棘閺佸府绱濋弰鎯х础閸涘﹨鐦?CosyVoice 閺堝秴濮熺粩顖ょ窗閹存垼顩﹀ù浣哥础閿?
#     # 婵″倹鐏夋稉宥呭鏉╂瑤绔寸悰宀嬬礉閺堝秴濮熺粩顖氬讲閼虫垝绗夐惌銉╀壕娴ｇ姾顩﹀ù浣哥础閿涘苯顕遍懛纾嬬箲閸?0 鐎涙濡幋鏍▎婵夌偑鈧?
#     form_data = {
#         "tts_text": tts_text, 
#         "prompt_text": prompt_text,
#         "stream": "true" if stream else "false" 
#     }
    
#     resp = COSY_SESSION.post(
#         COSYVOICE_URL,
#         data=form_data,  # 娴ｈ法鏁ら崠鍛儓 stream 閸欏倹鏆熼惃鍕煀鐞涖劌宕熼弫鐗堝祦
#         files={"prompt_wav": ("prompt.wav", prompt_wav, "application/octet-stream")},
#         stream=stream,   # 鏉╂瑦妲搁崨濠呯様 requests 鎼存挸顓归幋椋庮伂娑旂喕顩﹀ù浣哥础閹恒儲鏁?
#         timeout=300,
#     )
#     _last_cosy_ts = time.time()
#     return resp


def _cosyvoice_post(prompt_wav: io.BufferedIOBase, tts_text: str, prompt_text: str, stream: bool):
    """婢跺秶鏁ら崗銊ョ湰 COSY_SESSION 閸欐垼鎹ｇ拠閿嬬湴閵嗗倷绻氶幐?keep-alive閵?""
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
        amp = i / float(samples)  # 0->1 缁炬寧鈧?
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
    """鐏忛箖鍎存潻钘夊鏉╂垳鎶€闂堟瑩鐓堕惃?ramp閿涘矂浼╅崗宥囩崐閸欐ǜ鈧?""
    if ms <= 0:
        return b""
    n = int(sr * ms / 1000)
    return (np.zeros(n, dtype=np.int16)).tobytes()


def cosyvoice_stream_pcm_from_bytes(
        prompt_bytes: bytes, tts_text: str, prompt_text: str, req_id: str, apply_fade: bool = True
) -> Iterator[bytes]:
    """
    閺冄呮畱閳ユ粏绻涚紒顓熺ウ閳ユ繃膩瀵骏绱伴惄瀛樺复鏉堢懓鍩屾潏纭呮祮閸?CosyVoice 閻?PCM閿?
    妫ｆ牕瀵橀崑姘窗閸忋儯鈧礁鐔柈銊ヤ粵濞ｂ€冲毉閿涘本顔岄梻鏉戝讲闁鐣ч幎銈夋饯闂婄绱欓悽杈殶閻劍鏌熺拹鐔荤煑閿涘鈧?
    """
    resp = _cosyvoice_post(io.BytesIO(prompt_bytes), tts_text, prompt_text, stream=True)
    if resp.status_code != 200:
        detail = resp.text[:500]
        logger.error(f"[TTS][{req_id}] HTTP {resp.status_code} body={detail}")
        raise RuntimeError(f"CosyVoice 鐠嬪啰鏁ゆ径杈Е: HTTP {resp.status_code}, body={detail}")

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
                    continue  # 閸愬秵鏁€娑撯偓閻?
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
    閳?閸楁洖褰為崥鍫熷灇閿涙艾鐣弫瀛樺閸欐牗鍨?PCM 鐎涙濡敍灞借嫙閸︺劑顩荤亸鎯т粵濞ｂ€冲弳/濞ｂ€冲毉閵?
    鏉╂柨娲栭敍姝?6LE mono @ COSYVOICE_OUT_SR 閻?bytes
    """
    resp = _cosyvoice_post(io.BytesIO(prompt_bytes), tts_text, prompt_text, stream=True)
    if resp.status_code != 200:
        detail = resp.text[:500]
        raise RuntimeError(f"CosyVoice 鐠嬪啰鏁ゆ径杈Е: HTTP {resp.status_code}, body={detail}")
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


# ================== 閺傚府绱扮敮褍瀵查垾婊堚偓鎰綖濞翠讲鈧?==================
# 鐢冦仈閿涙瓉AGIC(4鐎涙濡?'VSEG') + LEN(uint32 little-endian)閿涘瞼鍔ч崥搴㈠复 LEN 鐎涙濡惃鍕綖鐎?PCM
MAGIC = b"VSEG"
HDR_SIZE = 8


def _frame_header(length: int) -> bytes:
    return MAGIC + struct.pack("<I", int(length))


def stream_sentences_as_framed(
        prompt_bytes: bytes, segments: List[str], prompt_text: str, req_id: str
) -> Iterator[bytes]:
    """
    閳?闁劕褰為崥鍫熷灇 -> 闁劕褰炴潏鎾冲毉閿涘牆鎶氶崠鏍电礆閿?
    濮ｅ繐褰炵敮?= [ 'VSEG'(4) | len(uint32LE) | PCM bytes(len) ]
    """
    for i, seg in enumerate(segments):
        logger.info(f"[TTS][{req_id}] sentence {i + 1}/{len(segments)}: {seg}")
        pcm = _synthesize_one_sentence_bytes(prompt_bytes, seg, prompt_text, req_id)
        yield _frame_header(len(pcm))
        yield pcm


# ================== 娣囨繃妞块敍鍫濆讲闁绱?==================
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


# ================== 閸嬨儱鎮嶅Λ鈧弻?& Favicon ==================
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


# ================== 鐠囩鐦芥禍铏诡吀閻?==================
@app.get("/speakers")
def speakers_list():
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
def speakers_get(spk_id: str):
    meta = load_json(spk_meta_path(spk_id), None)
    if not meta:
        raise HTTPException(status_code=404, detail="spk_id 娑撳秴鐡ㄩ崷?)
    return {
        "spk_id": spk_id,
        "meta": meta,
        "has_ref": os.path.exists(spk_wav_path(spk_id)),
    }


@app.put("/speakers/{spk_id}")
def speakers_update_text(spk_id: str, payload: Dict[str, Any] = Body(...)):
    meta_p = spk_meta_path(spk_id)
    meta = load_json(meta_p, None)
    if not meta:
        raise HTTPException(status_code=404, detail="spk_id 娑撳秴鐡ㄩ崷?)
    new_text = (payload or {}).get("prompt_text", "")
    if not new_text:
        raise HTTPException(status_code=400, detail="prompt_text 娑撳秷鍏樻稉铏光敄")
    meta["prompt_text"] = new_text
    meta["updated_at"] = int(time.time())
    save_json(meta_p, meta)
    with _REF_LOCK:
        ent = _REF_CACHE.get(spk_id)
        if ent:
            ent.prompt_text = new_text
            ent.updated_at = meta["updated_at"]
    return {"ok": True, "spk_id": spk_id, "prompt_text": new_text}

# 閺傛澘顤冮敍姘跺櫢閸涜棄鎮曠拠纾嬬樈娴?ID閿涘苯鑻熼崣顖氭倱閺冭埖娲块弬?prompt_text
@app.put("/speakers/{spk_id}/rename")
def speakers_rename(spk_id: str, payload: Dict[str, Any] = Body(...)):
    """
    鐏忓棗鍑￠張澶屾畱鐠囩鐦芥禍?spk_id 閺囨潙鎮曟稉鐑樻煀閻?spk_id閿涘苯褰查崥灞炬閺囧瓨鏌?prompt_text閵?

    鐠囬攱鐪版担鎾冲棘閺佸府绱?
    - new_id: 閺傛壆娈?spk_id
    - prompt_text: 閺囧瓨鏌婇崥搴ｆ畱閸欏倽鈧啯鏋冮張顒婄礄閸欘垳鏆€缁岀尨绱濋崚娆庣箽閹镐礁甯弬鍥ㄦ拱閿?

    鏉╂柨娲栭敍姝?ok": True, "spk_id": new_id, "prompt_text": prompt_text}
    """
    if payload is None:
        raise HTTPException(status_code=400, detail="missing body")
    new_id = (payload.get("new_id") or "").strip()
    new_text = (payload.get("prompt_text") or "").strip()
    if not new_id:
        raise HTTPException(status_code=400, detail="new_id 娑撳秷鍏樻稉铏光敄")
    # 婵″倹鐏夐崣顏呮Ц閺囧瓨鏌婇弬鍥ㄦ拱閼?id 娑撳秴褰夐敍灞筋槻閻?update
    if new_id == spk_id:
        # 鐠嬪啰鏁ら崢鐔告箒閺囧瓨鏌婇崙鑺ユ殶闁槒绶?
        if not new_text:
            raise HTTPException(status_code=400, detail="prompt_text 娑撳秷鍏樻稉铏光敄")
        meta_p = spk_meta_path(spk_id)
        meta = load_json(meta_p, None)
        if not meta:
            raise HTTPException(status_code=404, detail="spk_id 娑撳秴鐡ㄩ崷?)
        meta["prompt_text"] = new_text
        meta["updated_at"] = int(time.time())
        save_json(meta_p, meta)
        with _REF_LOCK:
            ent = _REF_CACHE.get(spk_id)
            if ent:
                ent.prompt_text = new_text
                ent.updated_at = meta["updated_at"]
        return {"ok": True, "spk_id": spk_id, "prompt_text": new_text}
    # 濡偓閺屻儲妫?id 閺勵垰鎯佺€涙ê婀?
    old_dir = spk_dir(spk_id)
    if not os.path.isdir(old_dir):
        raise HTTPException(status_code=404, detail="spk_id 娑撳秴鐡ㄩ崷?)
    # 濡偓閺屻儲鏌?id 閺勵垰鎯佸鎻掔摠閸?
    new_dir = spk_dir(new_id)
    if os.path.exists(new_dir):
        raise HTTPException(status_code=400, detail="new_id 瀹告彃鐡ㄩ崷?)
    # 闁插秴鎳￠崥宥囨窗瑜?
    try:
        os.rename(old_dir, new_dir)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"闁插秴鎳￠崥宥呫亼鐠? {e}")
    # 閺囧瓨鏌?meta閿涙艾顩ч弸?meta.json 鐎涙ê婀崚娆庢叏閺€?prompt_text 娑?updated_at
    meta_p = spk_meta_path(new_id)
    meta = load_json(meta_p, None) or {}
    if new_text:
        meta["prompt_text"] = new_text
    # 婵″倹鐏夊▽鈩冩箒 prompt_text 鐎涙顔岄敍灞藉灟娣囨繆鐦夐張澶屸敄鐎涙顑佹稉?
    if "prompt_text" not in meta:
        meta["prompt_text"] = new_text or ""
    meta["updated_at"] = int(time.time())
    save_json(meta_p, meta)
    # 閺囧瓨鏌婇崘鍛摠缂傛挸鐡?
    with _REF_LOCK:
        ent = _REF_CACHE.pop(spk_id, None)
        if ent:
            ent.prompt_text = meta.get("prompt_text", "")
            _REF_CACHE[new_id] = ent
    return {"ok": True, "spk_id": new_id, "prompt_text": meta.get("prompt_text", "")}


@app.delete("/speakers/{spk_id}")
def speakers_delete(spk_id: str):
    d = spk_dir(spk_id)
    if not os.path.isdir(d):
        raise HTTPException(status_code=404, detail="spk_id 娑撳秴鐡ㄩ崷?)
    shutil.rmtree(d)
    _invalidate_ref(spk_id)
    return {"ok": True, "deleted": spk_id}


@app.post("/speakers/register")
async def speakers_register(
        request: Request,
        audio: UploadFile = File(...),
        spk_id: Optional[str] = Form(None),
        prompt_text: Optional[str] = Form(None),
):
    """
    濞夈劌鍞界拠纾嬬樈娴滅尨绱?
    - 娑撳﹣绱堕崣鍌濃偓鍐叾妫版埊绱欓崣顖氼啇閸ｃ劍鐗稿蹇ョ礉閼奉亜濮╂潪?16k/閸楁洖锛愰柆?PCM16閿?
    - prompt_text 娑撹櫣鈹栭弮璺虹毦鐠?FunASR 鐠囧棗鍩嗛敍鍫熸弓闁板秶鐤?FUNASR_WS_URL 閸掓瑨鐑︽潻鍥风礆
    - 娣囨繂鐡ㄩ崚鐗堟拱閸?data/speakers/<spk_id> 楠炶泛鍟撻崗銉ュ敶鐎涙绱︾€?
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
            raise HTTPException(status_code=502, detail="閺堫亝褰佹笟娑樺棘閼板啯鏋冮張顒婄礉娑?FunASR 閺堫亣鐦戦崚顐㈠煂閺傚洦婀?)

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


# ================== 闂嗚埖鐗遍張顒€鎮庨幋鎰剁礄娑撳﹣绱堕崣鍌濃偓鍐叾妫版埊绱氶垾?閸氬本顒炴穱婵嗙摠 WAV ==================
def cosyvoice_infer_zero_shot_from_bytes(
        prompt_bytes: bytes,
        tts_text: str,
        prompt_text: str,
        out_wav: str,
        req_id: str = "",
) -> str:
    """
    閻劌寮懓鍐叾妫版垵鐡ч懞?+ prompt_text 閸?zero-shot 閸氬牊鍨氶敍灞藉晸 WAV閿涘湯16LE/mono閿涘鈧?
    - 閺堢喐婀?CosyVoice 鏉╂柨娲?S16LE mono 閻ㄥ嫬甯慨?PCM 濞翠降鈧?
    - 闁插洦鐗遍悳鍥︾喘閸忓牅绮犻崫宥呯安婢?`X-Sample-Rate`/`X-Audio-Sample-Rate` 鐠囪褰囬敍灞芥儊閸掓瑤濞囬悽?COSYVOICE_OUT_SR閵?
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
        raise RuntimeError(f"CosyVoice 鐠嬪啰鏁ゆ径杈Е: HTTP {resp.status_code}, body={detail}")

    try:
        try:
            sr = int(
                resp.headers.get("X-Sample-Rate")
                or resp.headers.get("X-Audio-Sample-Rate")
                or default_sr
            )
        except Exception:
            sr = default_sr

        # 閻劍鐖ｉ崙鍡楃氨 wave 閸愭瑱绱濋張鈧亸蹇庣贩鐠?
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


# ================== 閸氬牊鍨氱粩顖滃仯閿涙矮绗傛导鐘插棘閼板啴鐓舵０?==================
@app.post("/clone")
async def clone_voice(
        request: Request,
        audio: UploadFile = File(...),
        text: str = Form(...),
):
    """
    閸氬本顒為崥鍫熷灇閿涙矮绗傛导鐘插棘閼板啴鐓舵０?+ 閺傚洦婀?-> 鏉╂柨娲?WAV 閺傚洣娆?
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
            raise HTTPException(status_code=502, detail="FunASR 閺堫亣鐦戦崚顐㈠煂閺傚洦婀?)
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
        framed: int = Query(1, description="1=閹稿褰炵敮褍瀵叉潏鎾冲毉; 0=閸樼喎顫愭潻鐐电敾PCM濞翠緤绱欓崗鐓庮啇閿?),
):
    """
    閸忕厧顔愰敍姘瑐娴肩姴寮懓鍐叾妫版垹娈戝ù浣哥础閸氬牊鍨?
    - 姒涙顓?framed=1閿涙岸鈧劕褰炵敮褍瀵叉潏鎾冲毉閿涘牊甯归懡鎰剁礆
    - framed=0閿涙艾甯慨瀣箾缂?PCM 濞翠緤绱檒egacy閿?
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
            raise HTTPException(status_code=502, detail="FunASR 閺堫亣鐦戦崚顐㈠煂閺傚洦婀?)
        with open(tmp_16k, "rb") as f:
            prompt_bytes = f.read()

        segs = split_for_streaming(text)
        if not segs:
            raise HTTPException(status_code=400, detail="閺傚洦婀版稉铏光敄")

        if framed:
            # 閳?鐢冨閸欍儲绁?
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

        # 閸忕厧顔愰敍姘崇箾缂侇厽绁?legacy
        first_resp = _cosyvoice_post(io.BytesIO(prompt_bytes), segs[0], asr_text, stream=True)
        if first_resp.status_code != 200:
            detail = first_resp.text[:500]
            first_resp.close()
            raise HTTPException(status_code=502, detail=f"CosyVoice鏉╂柨娲杮first_resp.status_code}閿涙detail}")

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


# ================== 閸氬牊鍨氶敍姝磒k_id閿涘牓娼ù浣哥础/濞翠礁绱￠敍?==================
@app.post("/synthesize")
def tts_with_spkid(spk_id: str = Form(...), text: str = Form(...)):
    """
    闂堢偞绁﹀蹇ョ窗閸氬牊鍨氱€瑰本鏆?WAV 閸氬骸鍟€鏉╂柨娲?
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
        framed: int = Query(1, description="1=閹稿褰炵敮褍瀵叉潏鎾冲毉閿涘牓绮拋銈忕礆; 0=閸樼喎顫愭潻鐐电敾PCM濞翠緤绱欓崗鐓庮啇閿?),
):
# @app.post("/synthesize_stream")
# def tts_with_spkid_stream(
#         spk_id: str = Body(...),  # <--- 閺€瑙勫灇 Body
#         text: str = Body(...),    # <--- 閺€瑙勫灇 Body
#         framed: int = Query(1, description="1=閹稿褰炵敮褍瀵叉潏鎾冲毉閿涘牓绮拋銈忕礆; 0=閸樼喎顫愭潻鐐电敾PCM濞翠緤绱欓崗鐓庮啇閿?),
# ):
    """
    濞翠礁绱￠敍姘剁帛鐠併倐鈧粍瀵滈崣銉ユ姎閸栨牑鈧繐绱濋柅鎰綖閸氬牊鍨?闁劕褰為幘顓熸杹閵?
    - framed=1閿涙碍甯归懡鎰剁礉閸欍儱鐡欑€瑰本鏆ｉ敍宀冪珶閻ｅ苯閽╁鎴礉娑撳秳绱板瀣矙
    - framed=0閿涙艾鍚嬬€硅妫惃鍕箾缂?PCM 濞?
    """
    prompt_bytes, prompt_text, _ = _get_ref_cached(spk_id)
    segs = split_for_streaming(text)
    if not segs:
        raise HTTPException(status_code=400, detail="閺傚洦婀版稉铏光敄")
    req_id = _mk_req_id()

    if framed:
        # 閳?鐢冨閸欍儲绁﹂敍鍫ョ帛鐠併倧绱?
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

    # ---------- 閸忕厧顔愰敍姘崇箾缂?PCM 濞?legacy ----------
    first_resp = _cosyvoice_post(io.BytesIO(prompt_bytes), segs[0], prompt_text, stream=True)
    if first_resp.status_code != 200:
        detail = first_resp.text[:500]
        first_resp.close()
        raise HTTPException(status_code=502, detail=f"CosyVoice鏉╂柨娲杮first_resp.status_code}閿涙detail}")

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


# ======== 閺傛澘顤冮敍?chat/start 娣囨繂鐡ㄧ化鑽ょ埠閹绘劗銇氱拠?========
@app.post("/chat/start")
def chat_start(user_id: str = Form(...), system_prompt: str = Form("")):
    s = _sess_get(user_id)
    s["system_prompt"] = system_prompt or ""
    # 娑撳秹鍣哥純顔煎嚒閺?conversation_id閿涙稑顩ч棁鈧柌宥囩枂閸欘垯绱?reset=1
    return {"ok": True, "user_id": user_id, "conversation_id": s.get("conversation_id")}


# ======== 閺傛澘顤冮敍?chat/ask_tts_stream  Dify閳帒褰炵紓鎾冲暱閳墫osyVoice 閹稿褰炵敮褍瀵?========
@app.post("/chat/ask_tts_stream")
def chat_ask_tts_stream(
        spk_id: str = Form(...),
        user_id: str = Form(...),
        user_text: str = Form(...),  # 鏉╂瑥姘ㄩ弰?FunASR 閺堚偓缂佸牐鐦戦崚顐ゆ畱鏉╂瑥褰?
):
    """
    閸忔娊鏁銉﹀复閹恒儱褰涢敍?
    - 鐠囪褰?user_id 閻?system_prompt / conversation_id
    - 鏉╃偞甯?Dify SSE閿涘矁绔熷ù?token 鏉堢懓褰炵紓鎾冲暱
    - 濮ｅ繐褰炵拫鍐暏 CosyVoice 閸氬牊鍨氶敍灞煎▏閻劍鍨滄禒顒傜埠娑撯偓閻?VSEG 鐢冨閺嶇厧绱￠柅鎰綖娑撳褰?
    - 閼汇儲婀?WS 閸︺劎鍤庨敍灞界殺 llm_partial閿涘澅oken閿涘甯圭紒娆忓缁旑垱娲块弬鐗堝ⅵ鐎涙鏅ラ弸?
    - 閸撳秶顏懟銉よ厬閺傤叏绱橝bortController閿涘绱濆銈囨晸閹存劕娅掔亸鍡氬殰閻掑墎绮ㄩ弶?
    """
    prompt_bytes, prompt_text, _ = _get_ref_cached(spk_id)
    sess = _sess_get(user_id)
    system_prompt = sess.get("system_prompt", "")
    conv_id = sess.get("conversation_id")

    req_id = _mk_req_id()

    # 閸氬牊鍨氶弮鏈靛▏閻劎娈戦弽鍥╁仯閿涘奔浜掓笟鍨灲鐎规艾褰炵€涙劗绮ㄩ弶?
    punct = SENT_STRONG + (SENT_WEAK if USE_WEAK else "")

    def body_iter():
        """
        閸愬懘鍎撮悽鐔稿灇閸ｎ煉绱版潻顓濆敩婢堆勀侀崹?token閿涘本瀵滈崣銉ョ摍閸掑洤鍨庨獮鎯邦嚞濮?CosyVoice 閸氬牊鍨氶敍宀勨偓鎰綖鏉堟挸鍤妴?
        閸氬本妞傞崷銊ョ磻婵绗岀紒鎾存将閺冭埖娲块弬?_TTS_ACTIVE[user_id] 鐠佲剝鏆熼妴?
        瑜?_TTS_ACTIVE[user_id] > 0 閺冭绱濇导姘舵▎閺?ASR 鐏炲倷绱堕柅?asr_final 娴滃娆㈤敍宀勪缉閸忓秵绁﹀蹇撴礀缁涙梹婀￠梻?
        閻ㄥ嫯顕㈤棅瀹犵槕閸掝偆绮ㄩ弸婊嗩嚖娴ｆ粈绗呮稉鈧潪顔跨翻閸忋儯鈧?
        """
        # 缂傛挸鐡ㄨぐ鎾冲閸欍儱鐡欓惃?token 鎼村繐鍨?
        sent_buf: List[str] = []
        # 閺嶅洩顔囬張顒侇偧濞翠礁绱￠弰顖氭儊瀹告彃婀?_TTS_ACTIVE 娑擃叀顓搁弫?
        tts_marked = False
        try:
            # 閸︺劌绱戞慨瀣ウ瀵繐鎼锋惔鏂垮閿涘苯顤冮崝?TTS 濞茶濮╃拋鈩冩殶
            # 闁灝鍘ゆ径姘卞殠缁嬪鑻熼崣鎴︽６妫版﹫绱濇担璺ㄦ暏 setdefault+incr
            _TTS_ACTIVE[user_id] = _TTS_ACTIVE.get(user_id, 0) + 1
            tts_marked = True
            # 鏉╃偞甯?Dify閿涘矂鈧?token 鐠囪褰?
            tokens = dify_stream_chat(user_text, system_prompt, conv_id, user_id)
            for ev in tokens:
                et = ev.get("event")
                if et == "conv":
                    # 閺囧瓨鏌婃导姘崇樈 ID
                    _sess_set(user_id, conversation_id=ev.get("id"))
                elif et == "token":
                    t = ev.get("text", "")
                    if not t:
                        continue
                    # 閹恒劑鈧礁缍嬮崜?token 閸掔増澧嶉張澶婃躬缁?WS閿涘苯鐤勯悳鐗堢ウ瀵繐鐡ч獮?
                    ws_list = _WS.get(user_id) or []
                    for _ws in list(ws_list):
                        try:
                            asyncio.run(_ws.send_text(json.dumps({"type": "llm_partial", "text": t})))
                        except Exception:
                            pass
                    sent_buf.append(t)
                    tail = "".join(sent_buf)
                    # 濡偓閺屻儲婀亸鐐Ц閸氾箑鎯堥弽鍥╁仯閿涘苯鍨忛崣?
                    if any(p in tail[-3:] for p in punct):
                        text_piece = tail.strip()
                        if text_piece:
                            pcm = _synthesize_one_sentence_bytes(prompt_bytes, text_piece, prompt_text, req_id)
                            # 鐢冨鏉堟挸鍤?
                            yield _frame_header(len(pcm))
                            yield pcm
                        sent_buf.clear()
                elif et == "done":
                    break
            # 婢跺嫮鎮婇張鈧崥搴濈濞堥潧鐔?
            tail = "".join(sent_buf).strip()
            if tail:
                # 閹绘劙鍟嬮崜宥囶伂鐞涘瞼绮ㄩ弶?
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
            # 鐎广垺鍩涚粩顖欒厬閺?
            logger.info(f"[/chat/ask_tts_stream][{req_id}] client aborted")
        except Exception as e:
            logger.exception(f"[/chat/ask_tts_stream][{req_id}] error: {e}")
        finally:
            # 濞翠礁绱＄紒鎾存将閹存牔鑵戦弬顓熸閿涘苯娆㈡潻鐔峰櫤鐏?TTS 濞茶濮╃拋鈩冩殶閵嗗倻鏁辨禍?FunASR 鐠囧棗鍩嗙€涙ê婀鎯扮箿閿?
            # 閼汇儳鐝涢崡鍐插絿濞戝牆鐫嗛拕鎴掔窗鐎佃壈鍤ф稉濠佺鏉烆喚娈?asr_final 鐞氼偉顕ょ拋銈勮礋閺傛媽绶崗銉ｂ偓?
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
                # 婵″倹鐏夌拋鍓х枂娴滃棗娆㈡潻鐕傜礉閸掓瑥鎯庨崝銊ョ暰閺冭泛娅掗敍娑樻儊閸掓瑧鐝涢崡铏⒔鐞?
                try:
                    delay = POST_STREAM_DELAY_S
                except Exception:
                    delay = 0.0
                if delay and delay > 0:
                    try:
                        threading.Timer(delay, dec_tts).start()
                    except Exception:
                        # 閸ョ偤鈧偓閸掓壆鐝涢崡铏⒔鐞?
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


# ======== 閺傛澘顤冮敍姝怱 /talk/ws  娑撳﹨顢戦敍姝匔M16  娑撳顢戦敍娆癝R閺傚洦婀伴妴涓㎜M闁劌鍨庨弬鍥ㄦ拱 ========
@app.websocket("/talk/ws")
async def talk_ws(ws: WebSocket):
    """
    - 鐎广垺鍩涚粩顖濈箾閹恒儱鎮楅敍灞藉帥閸?{"type":"start","user_id":"xxx"}閿涘奔绠ｉ崥搴㈢爱濠ф劒绗夐弬顓炲絺娴滃矁绻橀崚?PCM16閿?6k mono閿?
    - 閸嬫粍顒涚拠纾嬬樈閸?{"type":"stop"}閿涘本婀囬崝锛勵伂閸欐垿鈧?is_speaking=False閿涘瞼鐡戝?FunASR 鏉╂柨娲?final
    - 閺堝秴濮熺粩顖氭躬鏉╁洨鈻兼稉顓炴倻鐎广垺鍩涚粩顖涘腹闁緤绱?
        {"type":"asr_partial","text":"..."} / {"type":"asr_final","text":"..."}
      閿涘潤lm_partial 閸?/chat/ask_tts_stream 娑擃厺绡冩导姘垛偓姘崇箖濮?WS 閹恒劌娲栭崜宥囶伂閿?
    """
    await ws.accept()
    user_id = None
    _asr = None  # FunASR WS
    ssl_ctx = None

    async def asr_reader():
        """
        閸氬骸褰撮崡蹇曗柤閿涙矮绮?FunASR 閹恒儲鏁圭拠鍡楀焼缂佹挻鐏夐獮鎯版祮閸欐垵鍩岄崜宥囶伂閵?
        瑜?_TTS_ACTIVE[user_id] > 0 閺冭绱濋幎鎴濆煑閸欐垿鈧?asr_final 娴滃娆㈤敍鍫㈢矒濮?
        閺嶅洤绻旈敍澶涚礉闁灝鍘ゅù浣哥础閸ョ偟鐡熼張鐔兼？閻ㄥ嫯顕㈤棅瀹犵槕閸掝偉顫﹁ぐ鎾茬稊閺傞绔存潪顔跨翻閸忋儯鈧?
        """
        nonlocal _asr
        try:
            while True:
                msg = await _asr.recv()
                try:
                    data = json.loads(msg)
                except Exception:
                    continue
                # 閺傚洦婀伴崘鍛啇
                text = data.get("text", "")
                if text:
                    try:
                        await ws.send_text(json.dumps({"type": "asr_partial", "text": text}))
                    except Exception:
                        pass
                # 婵″倹鐏夐弰顖涙付缂佸牏绮ㄩ弸婊愮礉閺嶈宓?TTS 濞茶濮╅悩鑸碘偓浣稿枀鐎规碍妲搁崥锕佹祮閸?
                if data.get("is_final", False):
                    try:
                        # 婵″倹鐏夎ぐ鎾冲閺堝妞块崝銊ф畱 TTS 濞翠緤绱濋崚娆庣瑝鐟曚礁褰傞柅浣规付缂佸牏绮ㄩ弸?
                        # user_id 閸?talk_ws 婢舵牕鐪版担婊呮暏閸?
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
                # 閹?PCM16 閻╁瓨甯撮崰鍌滅舶 FunASR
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
                # 濞夈劌鍞?WS 閸?_WS 閺勭姴鐨犻敍鍫濆讲閼宠棄鍑￠張澶婂従娴犳牞绻涢幒銉礆
                lst = _WS.get(user_id)
                if lst:
                    lst.append(ws)
                else:
                    _WS[user_id] = [ws]
                # 瀵よ櫣鐝涢崚?FunASR 閻?WS 鏉╃偞甯?
                if FUNASR_WS_URL.startswith("wss://"):
                    ssl_ctx = ssl.SSLContext();
                    ssl_ctx.check_hostname = False;
                    ssl_ctx.verify_mode = ssl.CERT_NONE
                _asr = await websockets.connect(FUNASR_WS_URL, subprotocols=["binary"], ping_interval=None, ssl=ssl_ctx)
                # 閸欐垿鈧?config閿涘牆婀痪?缁傝崵鍤庨柈钘夊讲瀹搞儰缍旈敍娑滅箹闁插本閮ㄩ悽銊ь瀲缁惧灝寮弫鎵矋閿?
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
                # 鐠ц渹绔存稉顏勬倵閸欐媽顕伴崡蹇曗柤
                asyncio.create_task(asr_reader())

            elif typ == "stop":
                # 鐟欙箑褰傜粩顖滃仯
                if _asr:
                    try:
                        await _asr.send(json.dumps({"is_speaking": False}))
                    except Exception:
                        pass

            elif typ == "interrupt":
                # 缂佹瑥澧犵粩顖欑娑擃亜娲栭幍褝绱欓崜宥囶伂娴兼俺鍤滃?abort HTTP TTS 濞翠緤绱?
                await ws.send_text(json.dumps({"type": "interrupted"}))

    finally:
        # 鏉╃偞甯撮崗鎶芥４閿涙矮绮?_WS 娑擃厾些闂勩倖顒?ws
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


# ======== 閺傛澘顤冮敍姝怱 /chat/ws 閻劋绨幒銊┾偓?LLM 閺傚洦婀伴敍鍫熸瀮閺堫剝浜版径鈺€绡冮柅鍌滄暏閿?========
@app.websocket("/chat/ws")
async def chat_msg_ws(ws: WebSocket):
    """
    閸撳秶顏崣顖氭躬閺傚洦婀板Ο鈥崇础娑撳绻涢幒銉︻劃 WS閿涘瞼鏁ゆ禍搴㈠复閺€?llm_partial 娴滃娆㈤妴?
    鐎广垺鍩涚粩顖炴付閸忓牆褰傞柅?{"type":"start","user_id":"..."} 濞夈劌鍞介弽鍥槕閵?
    閸欐垿鈧?{"type":"interrupt"} 閸欘垱褰佺粈鍝勬倵缁旑垯鑵戝顫礄閺佸牊鐏夌粵澶婃倱娴?talk/ws閿涘鈧?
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
                # 濞夈劌鍞?WS 閸?_WS 閺勭姴鐨?
                lst = _WS.get(user_id)
                if lst:
                    lst.append(ws)
                else:
                    _WS[user_id] = [ws]
            elif typ == "interrupt":
                # 缂佹瑥澧犵粩顖欑娑擃亞鈥樼拋?
                try:
                    await ws.send_text(json.dumps({"type": "interrupted"}))
                except Exception:
                    pass
    finally:
        # 閸忔娊妫存潻鐐村复閿涘瞼些闂?ws閿?chat/ws 娑撳秵绉归崣?_asr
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
        # 娴犲懎鍙ч梻顓″殰闊?WebSocket
        try:
            await ws.close()
        except Exception:
            pass
# ================== 閸忋儱褰涢幓鎰仛 ==================
# 閸氼垰濮╅崨鎴掓姢閿涘牏銇氭笟瀣剁礆閿?
# uvicorn serve05:app --host 0.0.0.0 --port 7002 --reload
