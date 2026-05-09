import base64
import io
import json
import mimetypes
import os
import secrets
import time
import uuid
from typing import Any, Dict, Tuple

import numpy as np
import requests
import soundfile as sf
from fastapi import BackgroundTasks, Body, Depends, File, Form, HTTPException, Query, UploadFile
from fastapi.responses import FileResponse


def register_proxy_openapi_routes(app, ctx: Dict[str, Any]):
    verify_token = ctx["verify_token"]
    verify_token_flexible = ctx["verify_token_flexible"]
    require_openapi_key = ctx["require_openapi_key"]
    OpenApiTtsRequest = ctx["OpenApiTtsRequest"]
    OpenApiChatRequest = ctx["OpenApiChatRequest"]
    OpenApiSongJobRequest = ctx["OpenApiSongJobRequest"]

    logger = ctx["logger"]
    DOWNLOAD_TIMEOUT_S = ctx["DOWNLOAD_TIMEOUT_S"]
    DOWNLOAD_POLL_INTERVAL_S = ctx["DOWNLOAD_POLL_INTERVAL_S"]
    MODEL3D_BASE = ctx["MODEL3D_BASE"]
    EMOTION_SERVICE_BASE = ctx["EMOTION_SERVICE_BASE"]
    COMFYUI_BASE = ctx["COMFYUI_BASE"]
    AVATAR_DOWNLOAD_DIR = ctx["AVATAR_DOWNLOAD_DIR"]
    POSE_DOWNLOAD_DIR = ctx["POSE_DOWNLOAD_DIR"]
    SONG_DOWNLOAD_DIR = ctx["SONG_DOWNLOAD_DIR"]
    VIDEO_DOWNLOAD_DIR = ctx["VIDEO_DOWNLOAD_DIR"]
    HUNYUAN_WORLD_BASE = ctx["HUNYUAN_WORLD_BASE"]
    SPACE_DOWNLOAD_DIR = ctx["SPACE_DOWNLOAD_DIR"]
    AUDIO_DOWNLOAD_DIR = ctx["AUDIO_DOWNLOAD_DIR"]
    MODEL3D_DOWNLOAD_DIR = ctx["MODEL3D_DOWNLOAD_DIR"]
    _PROXY_TASK_KIND = ctx["_PROXY_TASK_KIND"]
    COSYVOICE_OUT_SR = ctx["COSYVOICE_OUT_SR"]

    _refresh_song_task = ctx["_refresh_song_task"]
    _proxy_join_url = ctx["_proxy_join_url"]
    _safe_slug = ctx["_safe_slug"]
    _model3d_metadata_path = ctx["_model3d_metadata_path"]
    _load_model3d_task = ctx["_load_model3d_task"]
    _list_model3d_tasks = ctx["_list_model3d_tasks"]
    _load_comfyui_avatar_template = ctx["_load_comfyui_avatar_template"]
    _load_comfyui_pose_template = ctx["_load_comfyui_pose_template"]
    _load_comfyui_song_template = ctx["_load_comfyui_song_template"]
    _load_comfyui_video_template = ctx["_load_comfyui_video_template"]
    _find_prompt_node_id = ctx["_find_prompt_node_id"]
    _find_prompt_node_id_by_title = ctx["_find_prompt_node_id_by_title"]
    _avatar_task_dir = ctx["_avatar_task_dir"]
    _save_avatar_meta = ctx["_save_avatar_meta"]
    _load_avatar_task = ctx["_load_avatar_task"]
    _list_avatar_tasks = ctx["_list_avatar_tasks"]
    _pose_task_dir = ctx["_pose_task_dir"]
    _save_pose_meta = ctx["_save_pose_meta"]
    _load_pose_task = ctx["_load_pose_task"]
    _list_pose_tasks = ctx["_list_pose_tasks"]
    _song_task_dir = ctx["_song_task_dir"]
    _save_song_meta = ctx["_save_song_meta"]
    _load_song_task = ctx["_load_song_task"]
    _list_song_tasks = ctx["_list_song_tasks"]
    _video_task_dir = ctx["_video_task_dir"]
    _save_video_meta = ctx["_save_video_meta"]
    _load_video_task = ctx["_load_video_task"]
    _list_video_tasks = ctx["_list_video_tasks"]
    _comfyui_url = ctx["_comfyui_url"]
    _refresh_avatar_task = ctx["_refresh_avatar_task"]
    _refresh_pose_task = ctx["_refresh_pose_task"]
    _refresh_video_task = ctx["_refresh_video_task"]
    _get_ref_cached = ctx["_get_ref_cached"]
    _cosyvoice_post = ctx["_cosyvoice_post"]
    _dify_call_blocking = ctx["_dify_call_blocking"]
    _submit_json_proxy = ctx["_submit_json_proxy"]
    _submit_multipart_proxy = ctx["_submit_multipart_proxy"]
    _proxy_headers = ctx["_proxy_headers"]
    _fetch_remote_task = ctx["_fetch_remote_task"]
    _download_task_outputs = ctx["_download_task_outputs"]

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

    def _watch_and_download_avatar(task_id: str):
        deadline = time.time() + DOWNLOAD_TIMEOUT_S
        while time.time() < deadline:
            try:
                task = _refresh_avatar_task(task_id, allow_download=True)
                status = str(task.get("status") or "").lower()
                if status in ("completed", "failed"):
                    return
            except Exception as e:
                logger.warning(f"[avatar] poll task={task_id} failed: {e}")
            time.sleep(DOWNLOAD_POLL_INTERVAL_S)
        logger.warning(f"[avatar] task={task_id} timed out waiting for completion")

    def _watch_and_download_pose(task_id: str):
        deadline = time.time() + DOWNLOAD_TIMEOUT_S
        while time.time() < deadline:
            try:
                task = _refresh_pose_task(task_id, allow_download=True)
                status = str(task.get("status") or "").lower()
                if status in ("completed", "failed"):
                    return
            except Exception as e:
                logger.warning(f"[pose] poll task={task_id} failed: {e}")
            time.sleep(DOWNLOAD_POLL_INTERVAL_S)
        logger.warning(f"[pose] task={task_id} timed out waiting for completion")

    def _upload_avatar_source_to_comfyui(task_id: str, upload_name: str, image_bytes: bytes, content_type: str) -> Dict[str, Any]:
        url = _comfyui_url("/upload/image")
        try:
            resp = requests.post(
                url,
                data={"type": "input", "overwrite": "true"},
                files={"image": (upload_name, io.BytesIO(image_bytes), content_type or "application/octet-stream")},
                timeout=300,
            )
        except requests.RequestException as e:
            raise HTTPException(status_code=502, detail=f"Cannot upload image to ComfyUI: {e}")
        txt = resp.text or ""
        if not resp.ok:
            raise HTTPException(status_code=resp.status_code, detail=txt[:500] or f"ComfyUI upload error: {resp.status_code}")
        try:
            js = resp.json()
        except Exception:
            raise HTTPException(status_code=502, detail=f"ComfyUI upload response is not JSON: {txt[:300]}")
        if not isinstance(js, dict):
            raise HTTPException(status_code=502, detail=f"Unexpected ComfyUI upload response: {js}")
        returned_name = str(js.get("name") or js.get("filename") or upload_name).strip()
        if not returned_name:
            raise HTTPException(status_code=502, detail=f"ComfyUI upload missing filename: {js}")
        return js

    def _watch_and_download_video(task_id: str):
        deadline = time.time() + DOWNLOAD_TIMEOUT_S
        while time.time() < deadline:
            try:
                task = _refresh_video_task(task_id, allow_download=True)
                status = str(task.get("status") or "").lower()
                if status in ("completed", "failed"):
                    return
            except Exception as e:
                logger.warning(f"[video] poll task={task_id} failed: {e}")
            time.sleep(DOWNLOAD_POLL_INTERVAL_S)
        logger.warning(f"[video] task={task_id} timed out waiting for completion")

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

    @app.post("/proxy/emotion/jobs")
    async def proxy_emotion_create_job(file: UploadFile = File(...), _: Dict[str, Any] = Depends(verify_token)):
        filename = (file.filename or "upload.mp4").strip() or "upload.mp4"
        content_type = (file.content_type or "").strip()
        if content_type and not content_type.startswith("video/"):
            raise HTTPException(status_code=400, detail="请上传视频文件")

        file_bytes = await file.read()
        if not file_bytes:
            raise HTTPException(status_code=400, detail="上传文件不能为空")

        try:
            resp = requests.post(
                _proxy_join_url(EMOTION_SERVICE_BASE, "/api/analyze/jobs"),
                files={"file": (filename, io.BytesIO(file_bytes), content_type or "application/octet-stream")},
                timeout=120,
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

    @app.get("/proxy/emotion/jobs/{job_id}")
    def proxy_emotion_get_job(job_id: str, _: Dict[str, Any] = Depends(verify_token)):
        try:
            resp = requests.get(
                _proxy_join_url(EMOTION_SERVICE_BASE, f"/api/analyze/jobs/{job_id}"),
                timeout=60,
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

    @app.get("/proxy/emotion/jobs/{job_id}/result")
    def proxy_emotion_get_job_result(job_id: str, _: Dict[str, Any] = Depends(verify_token)):
        try:
            resp = requests.get(
                _proxy_join_url(EMOTION_SERVICE_BASE, f"/api/analyze/jobs/{job_id}/result"),
                timeout=60,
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

    @app.post("/proxy/generate_avatar")
    async def proxy_generate_avatar(
        background_tasks: BackgroundTasks,
        image: UploadFile = File(...),
        avatar_name: str = Form(""),
        lora_strength: float = Form(0.5),
        _: str = Depends(verify_token),
    ):
        filename = (image.filename or "avatar_input.png").strip() or "avatar_input.png"
        content_type = (image.content_type or "").split(";")[0].strip().lower()
        if content_type and not content_type.startswith("image/"):
            raise HTTPException(status_code=400, detail="image must be an image file")
        image_bytes = await image.read()
        if not image_bytes:
            raise HTTPException(status_code=400, detail="image is empty")

        task_id = uuid.uuid4().hex
        prompt = _load_comfyui_avatar_template()
        sampler_id = _find_prompt_node_id(prompt, "KSampler")
        load_image_id = _find_prompt_node_id(prompt, "LoadImage")
        lora_id = _find_prompt_node_id(prompt, "LoraLoader")
        if not load_image_id or not sampler_id or not lora_id:
            raise HTTPException(status_code=500, detail="workflow missing required avatar nodes")

        constrain_id = None
        for nid, node in (prompt or {}).items():
            if str(node.get("class_type") or "").startswith("ConstrainImage"):
                constrain_id = str(nid)
                break

        save_ids = [str(nid) for nid, node in (prompt or {}).items() if isinstance(node, dict) and node.get("class_type") == "SaveImage"]
        final_save_id = None
        for nid in save_ids:
            node = prompt.get(nid) or {}
            images_input = (node.get("inputs") or {}).get("images")
            if isinstance(images_input, list) and constrain_id and str(images_input[0]) == constrain_id:
                final_save_id = str(nid)
                break
        if not final_save_id and save_ids:
            final_save_id = save_ids[-1]
        if not final_save_id:
            raise HTTPException(status_code=500, detail="workflow missing final SaveImage node")

        seed_i = int(secrets.randbelow(2 ** 53))
        try:
            lora_strength_f = float(lora_strength)
        except Exception:
            lora_strength_f = 0.5

        ext = os.path.splitext(filename)[1].lower()
        if not ext:
            guessed_ext = mimetypes.guess_extension(content_type or "image/png") or ".png"
            ext = guessed_ext if guessed_ext.startswith(".") else f".{guessed_ext}"
        upload_name = f"avatar_input_{task_id}{ext}"
        upload_info = _upload_avatar_source_to_comfyui(task_id, upload_name, image_bytes, content_type)

        prompt[load_image_id].setdefault("inputs", {})
        prompt[load_image_id]["inputs"]["image"] = str(upload_info.get("name") or upload_name)
        prompt[sampler_id].setdefault("inputs", {})
        prompt[sampler_id]["inputs"]["seed"] = seed_i
        prompt[lora_id].setdefault("inputs", {})
        prompt[lora_id]["inputs"]["strength_model"] = lora_strength_f

        for nid in save_ids:
            prompt[nid].setdefault("inputs", {})
            prompt[nid]["inputs"]["filename_prefix"] = f"avatar/{task_id}" if nid == final_save_id else f"avatar_raw/{task_id}"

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

        os.makedirs(_avatar_task_dir(task_id), exist_ok=True)
        now_iso = time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime())
        source_filename = f"source{ext}"
        with open(os.path.join(_avatar_task_dir(task_id), source_filename), "wb") as f:
            f.write(image_bytes)

        meta = {
            "task_id": task_id,
            "task_kind": "avatar",
            "status": "queued",
            "progress": 0,
            "message": "queued",
            "scene_name": avatar_name or task_id,
            "avatar_name": avatar_name or task_id,
            "prompt": "",
            "reference_image": str((upload_info.get("name") or upload_name)),
            "lora_strength": lora_strength_f,
            "created_at": now_iso,
            "updated_at": now_iso,
            "request": {
                "avatar_name": avatar_name or "",
                "source_filename": filename,
                "lora_strength": lora_strength_f,
                "seed": seed_i,
            },
            "comfyui": {
                "base": COMFYUI_BASE,
                "prompt_id": prompt_id,
                "number": number,
                "final_save_node_id": final_save_id,
                "uploaded_image": str(upload_info.get("name") or upload_name),
                "uploaded_subfolder": str(upload_info.get("subfolder") or ""),
            },
            "files": {
                "metadata": "metadata.json",
                "source": source_filename,
            },
        }
        _save_avatar_meta(task_id, meta)
        background_tasks.add_task(_watch_and_download_avatar, task_id)

        return _load_avatar_task(task_id)

    @app.get("/proxy/avatars")
    def proxy_list_avatars(limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0), _: str = Depends(verify_token)):
        items = _list_avatar_tasks()
        sliced = items[offset: offset + limit]
        return {"items": sliced, "total": len(items), "limit": limit, "offset": offset}

    @app.get("/proxy/avatars/{task_id}")
    def proxy_avatar_detail(task_id: str, _: str = Depends(verify_token)):
        return _refresh_avatar_task(task_id, allow_download=True)

    @app.post("/proxy/generate_pose")
    def proxy_generate_pose(
        body: Dict[str, Any] = Body(...),
        background_tasks: BackgroundTasks = None,
        _: str = Depends(verify_token),
    ):
        prompt_text = str(body.get("prompt") or body.get("action_prompt") or "").strip()
        pose_name = str(body.get("pose_name") or body.get("scene_name") or "").strip()
        if not prompt_text:
            raise HTTPException(status_code=400, detail="prompt is required")

        task_id = uuid.uuid4().hex
        prompt = _load_comfyui_pose_template()
        encode_id = _find_prompt_node_id(prompt, "HYMotionEncodeText")
        generate_id = _find_prompt_node_id(prompt, "HYMotionGenerate")
        save_id = _find_prompt_node_id(prompt, "VHS_VideoCombine")
        if not encode_id or not generate_id:
            raise HTTPException(status_code=500, detail="workflow missing required HY-Motion nodes")

        try:
            duration_seconds_i = int(body.get("duration_seconds")) if body.get("duration_seconds") is not None else int(prompt[generate_id]["inputs"].get("duration") or 5)
        except Exception:
            duration_seconds_i = int(prompt[generate_id]["inputs"].get("duration") or 5)
        duration_seconds_i = max(1, min(60, duration_seconds_i))

        seed = body.get("seed")
        try:
            seed_i = int(seed) if seed is not None and str(seed).strip() != "" else int(secrets.randbelow(2 ** 31))
        except Exception:
            seed_i = int(secrets.randbelow(2 ** 31))

        try:
            cfg_scale_f = float(body.get("cfg_scale")) if body.get("cfg_scale") is not None else float(prompt[generate_id]["inputs"].get("cfg_scale") or 5)
        except Exception:
            cfg_scale_f = float(prompt[generate_id]["inputs"].get("cfg_scale") or 5)
        cfg_scale_f = max(0.1, min(20.0, cfg_scale_f))

        try:
            num_samples_i = int(body.get("num_samples")) if body.get("num_samples") is not None else int(prompt[generate_id]["inputs"].get("num_samples") or 1)
        except Exception:
            num_samples_i = int(prompt[generate_id]["inputs"].get("num_samples") or 1)
        num_samples_i = max(1, min(4, num_samples_i))

        prompt[encode_id].setdefault("inputs", {})
        prompt[encode_id]["inputs"]["text"] = prompt_text
        prompt[generate_id].setdefault("inputs", {})
        prompt[generate_id]["inputs"]["duration"] = duration_seconds_i
        prompt[generate_id]["inputs"]["seed"] = seed_i
        prompt[generate_id]["inputs"]["cfg_scale"] = cfg_scale_f
        prompt[generate_id]["inputs"]["num_samples"] = num_samples_i
        if save_id:
            prompt[save_id].setdefault("inputs", {})
            prompt[save_id]["inputs"]["filename_prefix"] = f"pose/{task_id}"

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

        os.makedirs(_pose_task_dir(task_id), exist_ok=True)
        now_iso = time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime())
        meta = {
            "task_id": task_id,
            "task_kind": "pose",
            "status": "queued",
            "progress": 0,
            "message": "queued",
            "scene_name": pose_name or task_id,
            "pose_name": pose_name or task_id,
            "prompt": prompt_text,
            "duration_seconds": duration_seconds_i,
            "created_at": now_iso,
            "updated_at": now_iso,
            "request": {
                "pose_name": pose_name or "",
                "prompt": prompt_text,
                "duration_seconds": duration_seconds_i,
                "seed": seed_i,
                "cfg_scale": cfg_scale_f,
                "num_samples": num_samples_i,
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
        _save_pose_meta(task_id, meta)

        if background_tasks is not None:
            background_tasks.add_task(_watch_and_download_pose, task_id)

        return _load_pose_task(task_id)

    @app.get("/proxy/poses")
    def proxy_list_poses(limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0), _: str = Depends(verify_token)):
        items = _list_pose_tasks()
        sliced = items[offset: offset + limit]
        return {"items": sliced, "total": len(items), "limit": limit, "offset": offset}

    @app.get("/proxy/poses/{task_id}")
    def proxy_pose_detail(task_id: str, _: str = Depends(verify_token)):
        return _refresh_pose_task(task_id, allow_download=True)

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

        task_id = uuid.uuid4().hex
        prompt = _load_comfyui_song_template()
        gen_id = _find_prompt_node_id(prompt, "HeartMuLaMusicGenerator")
        if not gen_id:
            raise HTTPException(status_code=500, detail="workflow missing HeartMuLaMusicGenerator node")

        duration_seconds = body.get("duration_seconds")
        if duration_seconds is None:
            duration_seconds = body.get("duration")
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
        for key in ["temperature", "top_k", "cfg_scale"]:
            if key in body and body.get(key) is not None:
                prompt[gen_id]["inputs"][key] = body.get(key)

        save_id = _find_prompt_node_id(prompt, "SaveAudio")
        if save_id:
            prompt[save_id].setdefault("inputs", {})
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

    @app.post("/proxy/generate_video")
    def proxy_generate_video(
        body: Dict[str, Any] = Body(...),
        background_tasks: BackgroundTasks = None,
        _: str = Depends(verify_token),
    ):
        prompt_text = str(body.get("prompt") or "").strip()
        negative_prompt = str(body.get("negative_prompt") or "").strip()
        video_name = str(body.get("video_name") or body.get("scene_name") or "").strip()
        if not prompt_text:
            raise HTTPException(status_code=400, detail="prompt is required")

        task_id = uuid.uuid4().hex
        prompt = _load_comfyui_video_template()
        positive_id = _find_prompt_node_id_by_title(prompt, "CLIP Text Encode (Positive Prompt)")
        negative_id = _find_prompt_node_id_by_title(prompt, "CLIP Text Encode (Negative Prompt)")
        latent_id = _find_prompt_node_id(prompt, "EmptyHunyuanLatentVideo")
        save_id = _find_prompt_node_id(prompt, "SaveVideo")
        fps_id = _find_prompt_node_id_by_title(prompt, "Float (FPS)")
        duration_id = _find_prompt_node_id_by_title(prompt, "Float (Duration)")
        lightning_id = _find_prompt_node_id_by_title(prompt, "Enable Lightning LoRA")
        if not positive_id or not latent_id or not save_id or not fps_id or not duration_id:
            raise HTTPException(status_code=500, detail="workflow missing required video nodes")

        try:
            width_i = int(body.get("width")) if body.get("width") is not None else int(prompt[latent_id]["inputs"].get("width") or 640)
        except Exception:
            width_i = int(prompt[latent_id]["inputs"].get("width") or 640)
        try:
            height_i = int(body.get("height")) if body.get("height") is not None else int(prompt[latent_id]["inputs"].get("height") or 640)
        except Exception:
            height_i = int(prompt[latent_id]["inputs"].get("height") or 640)
        try:
            duration_seconds_f = float(body.get("duration_seconds")) if body.get("duration_seconds") is not None else float(prompt[duration_id]["inputs"].get("value") or 5)
        except Exception:
            duration_seconds_f = float(prompt[duration_id]["inputs"].get("value") or 5)
        try:
            fps_f = float(body.get("fps")) if body.get("fps") is not None else float(prompt[fps_id]["inputs"].get("value") or 16)
        except Exception:
            fps_f = float(prompt[fps_id]["inputs"].get("value") or 16)

        width_i = max(256, min(2048, width_i))
        height_i = max(256, min(2048, height_i))
        duration_seconds_f = max(1.0, min(30.0, duration_seconds_f))
        fps_f = max(1.0, min(60.0, fps_f))

        seed = body.get("seed")
        try:
            seed_i = int(seed) if seed is not None and str(seed).strip() != "" else int(secrets.randbelow(2 ** 53))
        except Exception:
            seed_i = int(secrets.randbelow(2 ** 53))

        prompt[positive_id].setdefault("inputs", {})
        prompt[positive_id]["inputs"]["text"] = prompt_text
        if negative_prompt and negative_id:
            prompt[negative_id].setdefault("inputs", {})
            prompt[negative_id]["inputs"]["text"] = negative_prompt

        prompt[latent_id].setdefault("inputs", {})
        prompt[latent_id]["inputs"]["width"] = width_i
        prompt[latent_id]["inputs"]["height"] = height_i

        prompt[fps_id].setdefault("inputs", {})
        prompt[fps_id]["inputs"]["value"] = fps_f
        prompt[duration_id].setdefault("inputs", {})
        prompt[duration_id]["inputs"]["value"] = duration_seconds_f

        if lightning_id and body.get("enable_lightning_lora") is not None:
            prompt[lightning_id].setdefault("inputs", {})
            prompt[lightning_id]["inputs"]["value"] = bool(body.get("enable_lightning_lora"))

        for node in prompt.values():
            if isinstance(node, dict) and node.get("class_type") == "KSamplerAdvanced":
                inputs = node.setdefault("inputs", {})
                if str(inputs.get("add_noise") or "").lower() == "enable":
                    inputs["noise_seed"] = seed_i

        prompt[save_id].setdefault("inputs", {})
        prompt[save_id]["inputs"]["filename_prefix"] = f"video/{task_id}"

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

        os.makedirs(_video_task_dir(task_id), exist_ok=True)
        now_iso = time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime())
        meta = {
            "task_id": task_id,
            "task_kind": "video",
            "status": "queued",
            "progress": 0,
            "message": "queued",
            "scene_name": video_name or task_id,
            "video_name": video_name or task_id,
            "prompt": prompt_text,
            "negative_prompt": negative_prompt,
            "created_at": now_iso,
            "updated_at": now_iso,
            "request": {
                "video_name": video_name or "",
                "prompt": prompt_text,
                "negative_prompt": negative_prompt,
                "width": width_i,
                "height": height_i,
                "duration_seconds": duration_seconds_f,
                "fps": fps_f,
                "seed": seed_i,
                "enable_lightning_lora": bool(body.get("enable_lightning_lora")) if body.get("enable_lightning_lora") is not None else None,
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
        _save_video_meta(task_id, meta)

        if background_tasks is not None:
            background_tasks.add_task(_watch_and_download_video, task_id)

        return _load_video_task(task_id)

    @app.get("/proxy/videos")
    def proxy_list_videos(limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0), _: str = Depends(verify_token)):
        items = _list_video_tasks()
        sliced = items[offset: offset + limit]
        return {"items": sliced, "total": len(items), "limit": limit, "offset": offset}

    @app.get("/proxy/videos/{task_id}")
    def proxy_video_detail(task_id: str, _: str = Depends(verify_token)):
        return _refresh_video_task(task_id, allow_download=True)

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
        task = proxy_generate_song(body=req.dict(exclude_none=True), background_tasks=background_tasks, _=None)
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
            "avatar": AVATAR_DOWNLOAD_DIR,
            "pose": POSE_DOWNLOAD_DIR,
            "space": SPACE_DOWNLOAD_DIR,
            "audio": AUDIO_DOWNLOAD_DIR,
            "model3d": MODEL3D_DOWNLOAD_DIR,
            "song": SONG_DOWNLOAD_DIR,
            "video": VIDEO_DOWNLOAD_DIR,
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
