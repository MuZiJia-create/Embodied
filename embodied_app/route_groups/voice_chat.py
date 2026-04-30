import asyncio
import base64
import io
import json
import os
import shutil
import ssl
import tempfile
import threading
import time
import uuid
from typing import Any, Dict, List, Optional

import numpy as np
import soundfile as sf
import websockets
from fastapi import Body, Depends, File, Form, HTTPException, Query, Request, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse


def register_voice_chat_routes(app, ctx: Dict[str, Any]):
    verify_token = ctx["verify_token"]
    require_admin = ctx["require_admin"]

    FUNASR_WS_URL = ctx["FUNASR_WS_URL"]
    COSYVOICE_URL = ctx["COSYVOICE_URL"]
    COSYVOICE_OUT_SR = ctx["COSYVOICE_OUT_SR"]
    STREAM_CHUNK_BYTES = ctx["STREAM_CHUNK_BYTES"]
    FADE_MS = ctx["FADE_MS"]
    GUARD_SIL_MS = ctx["GUARD_SIL_MS"]
    POST_STREAM_DELAY_S = ctx["POST_STREAM_DELAY_S"]
    SPEAKER_DIR = ctx["SPEAKER_DIR"]
    CHUNK_SIZE = ctx["CHUNK_SIZE"]
    CHUNK_INTERVAL = ctx["CHUNK_INTERVAL"]
    ENC_CHUNK_LOOK_BACK = ctx["ENC_CHUNK_LOOK_BACK"]
    DEC_CHUNK_LOOK_BACK = ctx["DEC_CHUNK_LOOK_BACK"]
    USE_ITN = ctx["USE_ITN"]
    SENT_STRONG = ctx["SENT_STRONG"]
    SENT_WEAK = ctx["SENT_WEAK"]
    USE_WEAK = ctx["USE_WEAK"]

    logger = ctx["logger"]
    _REF_CACHE = ctx["_REF_CACHE"]
    _REF_LOCK = ctx["_REF_LOCK"]
    _REF_MAX = ctx["_REF_MAX"]
    _RefEntry = ctx["_RefEntry"]
    _invalidate_ref = ctx["_invalidate_ref"]
    _mk_req_id = ctx["_mk_req_id"]
    spk_dir = ctx["spk_dir"]
    spk_meta_path = ctx["spk_meta_path"]
    spk_wav_path = ctx["spk_wav_path"]
    load_json = ctx["load_json"]
    save_json = ctx["save_json"]
    ffmpeg_to_wav16 = ctx["ffmpeg_to_wav16"]
    need_ffmpeg = ctx["need_ffmpeg"]
    ensure_wav_16k_mono_pcm16 = ctx["ensure_wav_16k_mono_pcm16"]
    funasr_recognize_from_wav16 = ctx["funasr_recognize_from_wav16"]
    split_for_streaming = ctx["split_for_streaming"]
    stream_sentences_as_framed = ctx["stream_sentences_as_framed"]
    _cosyvoice_post = ctx["_cosyvoice_post"]
    _fade_in_bytes = ctx["_fade_in_bytes"]
    _fade_out_append = ctx["_fade_out_append"]
    cosyvoice_stream_pcm_from_bytes = ctx["cosyvoice_stream_pcm_from_bytes"]
    _get_ref_cached = ctx["_get_ref_cached"]
    _sess_get = ctx["_sess_get"]
    dify_stream_chat = ctx["dify_stream_chat"]
    _sess_set = ctx["_sess_set"]
    _WS = ctx["_WS"]
    _synthesize_one_sentence_bytes = ctx["_synthesize_one_sentence_bytes"]
    _frame_header = ctx["_frame_header"]
    _TTS_ACTIVE = ctx["_TTS_ACTIVE"]
    COSY_SESSION = ctx["COSY_SESSION"]

    def _remove_ws_client(user_id: Optional[str], ws: WebSocket):
        if not user_id:
            return
        lst = _WS.get(user_id)
        if not lst:
            return
        try:
            lst.remove(ws)
        except ValueError:
            pass
        if not lst:
            _WS.pop(user_id, None)

    def cosyvoice_infer_zero_shot_from_bytes(
        prompt_bytes: bytes,
        tts_text: str,
        prompt_text: str,
        out_wav: str,
        req_id: str = "",
    ) -> str:
        """
        用参考音频字节 + prompt_text 做 zero-shot 合成，写 WAV（S16LE/mono）。
        """
        resp = COSY_SESSION.post(
            COSYVOICE_URL,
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
                    or COSYVOICE_OUT_SR
                )
            except Exception:
                sr = COSYVOICE_OUT_SR

            import wave

            with wave.open(out_wav, "wb") as wav_file:
                wav_file.setnchannels(1)
                wav_file.setsampwidth(2)
                wav_file.setframerate(sr)
                for chunk in resp.iter_content(1024):
                    if chunk:
                        wav_file.writeframes(chunk)

            logger.info(f"[TTS][{req_id}] saved wav -> {out_wav} @ {sr}Hz")
            return out_wav
        finally:
            try:
                resp.close()
            except Exception:
                pass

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

    @app.get("/speakers")
    def speakers_list(_: Dict[str, Any] = Depends(verify_token)):
        items = []
        if os.path.isdir(SPEAKER_DIR):
            for sid in os.listdir(SPEAKER_DIR):
                speaker_root = spk_dir(sid)
                if not os.path.isdir(speaker_root):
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
        items.sort(key=lambda item: (item.get("updated_at") or 0), reverse=True)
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

    @app.put("/speakers/{spk_id}/rename")
    def speakers_rename(spk_id: str, payload: Dict[str, Any] = Body(...), _: Dict[str, Any] = Depends(require_admin)):
        """
        将已有的说话人 spk_id 更名为新的 spk_id，可同时更新 prompt_text。
        """
        if payload is None:
            raise HTTPException(status_code=400, detail="missing body")
        new_id = (payload.get("new_id") or "").strip()
        new_text = (payload.get("prompt_text") or "").strip()
        if not new_id:
            raise HTTPException(status_code=400, detail="new_id 不能为空")
        if new_id == spk_id:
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

        old_dir = spk_dir(spk_id)
        if not os.path.isdir(old_dir):
            raise HTTPException(status_code=404, detail="spk_id 不存在")
        new_dir = spk_dir(new_id)
        if os.path.exists(new_dir):
            raise HTTPException(status_code=400, detail="new_id 已存在")
        try:
            os.rename(old_dir, new_dir)
        except Exception as e:
            raise HTTPException(status_code=500, detail=f"重命名失败: {e}")

        meta_p = spk_meta_path(new_id)
        meta = load_json(meta_p, None) or {}
        if new_text:
            meta["prompt_text"] = new_text
        if "prompt_text" not in meta:
            meta["prompt_text"] = new_text or ""
        meta["updated_at"] = int(time.time())
        save_json(meta_p, meta)

        with _REF_LOCK:
            ent = _REF_CACHE.pop(spk_id, None)
            if ent:
                ent.prompt_text = meta.get("prompt_text", "")
                _REF_CACHE[new_id] = ent
        return {"ok": True, "spk_id": new_id, "prompt_text": meta.get("prompt_text", "")}

    @app.delete("/speakers/{spk_id}")
    def speakers_delete(spk_id: str, _: Dict[str, Any] = Depends(require_admin)):
        speaker_root = spk_dir(spk_id)
        if not os.path.isdir(speaker_root):
            raise HTTPException(status_code=404, detail="spk_id 不存在")
        shutil.rmtree(speaker_root)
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
        注册说话人：保存参考音频，必要时通过 FunASR 自动补齐参考文本。
        """
        del request
        req_id = _mk_req_id()
        if not spk_id:
            spk_id = uuid.uuid4().hex
        speaker_root = spk_dir(spk_id)
        os.makedirs(speaker_root, exist_ok=True)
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
                speaker_bytes = f.read()
            with _REF_LOCK:
                if len(_REF_CACHE) >= _REF_MAX:
                    _REF_CACHE.pop(next(iter(_REF_CACHE)))
                _REF_CACHE[spk_id] = _RefEntry(speaker_bytes, now, prompt_text)

            return {"spk_id": spk_id, "prompt_text": prompt_text, "req_id": req_id}
        except HTTPException:
            raise
        except Exception as e:
            logger.exception(f"[/speakers/register][{req_id}] error")
            return JSONResponse(status_code=500, content={"error": str(e), "req_id": req_id})
        finally:
            for path in (tmp_raw, tmp_16k):
                if path and os.path.exists(path):
                    try:
                        os.remove(path)
                    except Exception:
                        pass

    @app.post("/clone")
    async def clone_voice(
        request: Request,
        audio: UploadFile = File(...),
        text: str = Form(...),
        _: Dict[str, Any] = Depends(verify_token),
    ):
        """
        同步合成：上传参考音频 + 文本 -> 返回 WAV 文件。
        """
        del request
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
                out_path,
                media_type="audio/wav",
                filename="result.wav",
                headers={"X-Request-ID": req_id},
            )
        except HTTPException:
            raise
        except Exception as e:
            logger.exception(f"[/clone][{req_id}] error")
            return JSONResponse(status_code=500, content={"error": str(e), "req_id": req_id})
        finally:
            for path in (tmp_raw, tmp_16k):
                if path and os.path.exists(path):
                    try:
                        os.remove(path)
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
        上传参考音频的流式合成，默认返回逐句帧化音频流。
        """
        del request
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
                        for chunk in cosyvoice_stream_pcm_from_bytes(prompt_bytes, seg, asr_text, req_id, apply_fade=True):
                            yield chunk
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
            for path in (tmp_raw, tmp_16k):
                if path and os.path.exists(path):
                    try:
                        os.remove(path)
                    except Exception:
                        pass

    @app.post("/synthesize")
    def tts_with_spkid(spk_id: str = Form(...), text: str = Form(...), _: Dict[str, Any] = Depends(verify_token)):
        """
        非流式：合成完整 WAV 后再返回。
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
            sf.write(out_path, pcm_np, samplerate=COSYVOICE_OUT_SR, subtype="PCM_16")
            return FileResponse(
                out_path,
                media_type="audio/wav",
                filename="tts.wav",
                headers={"X-Request-ID": req_id},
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
        """
        流式：默认按句帧化，兼容旧的连续 PCM 流。
        """
        prompt_bytes, prompt_text, _ = _get_ref_cached(spk_id)
        segs = split_for_streaming(text)
        if not segs:
            raise HTTPException(status_code=400, detail="文本为空")
        req_id = _mk_req_id()

        if framed:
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
                    for chunk in cosyvoice_stream_pcm_from_bytes(prompt_bytes, seg, prompt_text, req_id, apply_fade=True):
                        yield chunk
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

    @app.post("/chat/start")
    def chat_start(user_id: str = Form(...), system_prompt: str = Form(""), _: Dict[str, Any] = Depends(verify_token)):
        session = _sess_get(user_id)
        session["system_prompt"] = system_prompt or ""
        return {"ok": True, "user_id": user_id, "conversation_id": session.get("conversation_id")}

    @app.post("/chat/ask_tts_stream")
    def chat_ask_tts_stream(
        spk_id: str = Form(...),
        user_id: str = Form(...),
        user_text: str = Form(...),
        _: Dict[str, Any] = Depends(verify_token),
    ):
        """
        Dify 流式返回文本，服务端按句合成并持续向前端输出帧化音频流。
        """
        prompt_bytes, prompt_text, _ = _get_ref_cached(spk_id)
        session = _sess_get(user_id)
        system_prompt = session.get("system_prompt", "")
        conv_id = session.get("conversation_id")
        req_id = _mk_req_id()
        punct = SENT_STRONG + (SENT_WEAK if USE_WEAK else "")

        def body_iter():
            sent_buf: List[str] = []
            tts_marked = False
            try:
                _TTS_ACTIVE[user_id] = _TTS_ACTIVE.get(user_id, 0) + 1
                tts_marked = True
                tokens = dify_stream_chat(user_text, system_prompt, conv_id, user_id)
                for ev in tokens:
                    event_type = ev.get("event")
                    if event_type == "conv":
                        _sess_set(user_id, conversation_id=ev.get("id"))
                    elif event_type == "token":
                        token_text = ev.get("text", "")
                        if not token_text:
                            continue
                        for client_ws in list(_WS.get(user_id) or []):
                            try:
                                asyncio.run(client_ws.send_text(json.dumps({"type": "llm_partial", "text": token_text})))
                            except Exception:
                                pass
                        sent_buf.append(token_text)
                        tail = "".join(sent_buf)
                        if any(p in tail[-3:] for p in punct):
                            text_piece = tail.strip()
                            if text_piece:
                                pcm = _synthesize_one_sentence_bytes(prompt_bytes, text_piece, prompt_text, req_id)
                                yield _frame_header(len(pcm))
                                yield pcm
                            sent_buf.clear()
                    elif event_type == "done":
                        break

                tail = "".join(sent_buf).strip()
                if tail:
                    for client_ws in list(_WS.get(user_id) or []):
                        try:
                            asyncio.run(client_ws.send_text(json.dumps({"type": "llm_partial", "text": "\n"})))
                        except Exception:
                            pass
                    pcm = _synthesize_one_sentence_bytes(prompt_bytes, tail, prompt_text, req_id)
                    yield _frame_header(len(pcm))
                    yield pcm
            except GeneratorExit:
                logger.info(f"[/chat/ask_tts_stream][{req_id}] client aborted")
            except Exception as e:
                logger.exception(f"[/chat/ask_tts_stream][{req_id}] error: {e}")
            finally:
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

                    try:
                        delay = POST_STREAM_DELAY_S
                    except Exception:
                        delay = 0.0
                    if delay and delay > 0:
                        try:
                            threading.Timer(delay, dec_tts).start()
                        except Exception:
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

    @app.websocket("/talk/ws")
    async def talk_ws(ws: WebSocket):
        """
        上行 PCM16 音频到 FunASR，下行识别文本与 LLM 实时字幕。
        """
        await ws.accept()
        user_id = None
        _asr = None
        ssl_ctx = None

        async def asr_reader():
            nonlocal _asr
            try:
                while True:
                    msg = await _asr.recv()
                    try:
                        data = json.loads(msg)
                    except Exception:
                        continue
                    text = data.get("text", "")
                    if text:
                        try:
                            await ws.send_text(json.dumps({"type": "asr_partial", "text": text}))
                        except Exception:
                            pass
                    if data.get("is_final", False):
                        try:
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

                if (chunk_bytes := data.get("bytes")) is not None:
                    if _asr:
                        await _asr.send(chunk_bytes)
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
                    current_list = _WS.get(user_id)
                    if current_list:
                        current_list.append(ws)
                    else:
                        _WS[user_id] = [ws]
                    if FUNASR_WS_URL.startswith("wss://"):
                        ssl_ctx = ssl.SSLContext()
                        ssl_ctx.check_hostname = False
                        ssl_ctx.verify_mode = ssl.CERT_NONE
                    _asr = await websockets.connect(
                        FUNASR_WS_URL,
                        subprotocols=["binary"],
                        ping_interval=None,
                        ssl=ssl_ctx,
                    )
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
                    asyncio.create_task(asr_reader())
                elif typ == "stop":
                    if _asr:
                        try:
                            await _asr.send(json.dumps({"is_speaking": False}))
                        except Exception:
                            pass
                elif typ == "interrupt":
                    await ws.send_text(json.dumps({"type": "interrupted"}))
        finally:
            try:
                _remove_ws_client(user_id, ws)
            except Exception:
                pass

    @app.websocket("/chat/ws")
    async def chat_msg_ws(ws: WebSocket):
        """
        文本聊天模式下的字幕推送通道。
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
                    current_list = _WS.get(user_id)
                    if current_list:
                        current_list.append(ws)
                    else:
                        _WS[user_id] = [ws]
                elif typ == "interrupt":
                    try:
                        await ws.send_text(json.dumps({"type": "interrupted"}))
                    except Exception:
                        pass
        finally:
            try:
                _remove_ws_client(user_id, ws)
            except Exception:
                pass
            try:
                await ws.close()
            except Exception:
                pass
