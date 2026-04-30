import time
from typing import Any, Dict

from fastapi import Depends, HTTPException, Query


def register_admin_api_routes(app, ctx: Dict[str, Any]):
    CreateUserRequest = ctx["CreateUserRequest"]
    UpdateUserRequest = ctx["UpdateUserRequest"]
    CreateApiModuleRequest = ctx["CreateApiModuleRequest"]
    UpdateApiModuleRequest = ctx["UpdateApiModuleRequest"]
    CreateApiKeyRequest = ctx["CreateApiKeyRequest"]
    UpdateApiKeyRequest = ctx["UpdateApiKeyRequest"]
    CreateOpenApiClientRequest = ctx["CreateOpenApiClientRequest"]
    UpdateOpenApiClientRequest = ctx["UpdateOpenApiClientRequest"]
    CreateOpenApiKeyRequest = ctx["CreateOpenApiKeyRequest"]
    UpdateOpenApiKeyRequest = ctx["UpdateOpenApiKeyRequest"]

    _validate_username = ctx["_validate_username"]
    _validate_password = ctx["_validate_password"]
    _create_user = ctx["_create_user"]
    _get_user_by_id = ctx["_get_user_by_id"]
    _get_user_by_username = ctx["_get_user_by_username"]
    _is_user_expired = ctx["_is_user_expired"]
    _public_user = ctx["_public_user"]
    _count_active_admins = ctx["_count_active_admins"]
    _update_user = ctx["_update_user"]
    _delete_user = ctx["_delete_user"]
    verify_token = ctx["verify_token"]
    require_admin = ctx["require_admin"]
    _openapi_owner_scope = ctx["_openapi_owner_scope"]
    _list_users = ctx["_list_users"]
    SYSTEM_API_MODULES = ctx["SYSTEM_API_MODULES"]
    _seed_api_modules = ctx["_seed_api_modules"]
    _list_api_modules = ctx["_list_api_modules"]
    _create_api_module = ctx["_create_api_module"]
    _get_api_module = ctx["_get_api_module"]
    _public_api_module = ctx["_public_api_module"]
    _update_api_module = ctx["_update_api_module"]
    _delete_api_module = ctx["_delete_api_module"]
    _list_api_keys = ctx["_list_api_keys"]
    _create_api_key = ctx["_create_api_key"]
    _get_api_key = ctx["_get_api_key"]
    _public_api_key = ctx["_public_api_key"]
    _update_api_key = ctx["_update_api_key"]
    _delete_api_key = ctx["_delete_api_key"]
    _list_openapi_clients = ctx["_list_openapi_clients"]
    _create_openapi_client = ctx["_create_openapi_client"]
    _get_openapi_client = ctx["_get_openapi_client"]
    _public_openapi_client = ctx["_public_openapi_client"]
    _update_openapi_client = ctx["_update_openapi_client"]
    _delete_openapi_client = ctx["_delete_openapi_client"]
    _list_openapi_modules = ctx["_list_openapi_modules"]
    _list_openapi_keys = ctx["_list_openapi_keys"]
    _create_openapi_key = ctx["_create_openapi_key"]
    _get_openapi_key_row = ctx["_get_openapi_key_row"]
    _public_openapi_key = ctx["_public_openapi_key"]
    _update_openapi_key = ctx["_update_openapi_key"]
    _delete_openapi_key = ctx["_delete_openapi_key"]
    _list_openapi_access_logs = ctx["_list_openapi_access_logs"]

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
        user_id = _create_user(
            username,
            password,
            role=role,
            is_active=req.is_active,
            account_expires_at=req.account_expires_at,
        )
        user = _get_user_by_id(user_id)
        return {"ok": True, "user": _public_user(user)}

    @app.put("/admin/users/{user_id}")
    def admin_update_user(user_id: int, req: UpdateUserRequest, current_user: Dict[str, Any] = Depends(require_admin)):
        user = _get_user_by_id(user_id)
        if not user:
            raise HTTPException(status_code=404, detail="用户不存在")
        fields_set = getattr(req, "model_fields_set", getattr(req, "__fields_set__", set()))
        role = req.role.strip().lower() if req.role is not None else None
        password = _validate_password(req.password) if req.password is not None else None
        if role is not None and role not in {"admin", "user"}:
            raise HTTPException(status_code=400, detail="role 仅支持 admin 或 user")
        if user["id"] == current_user["id"] and req.is_active is False:
            raise HTTPException(status_code=400, detail="不能禁用当前登录管理员")
        if user["role"] == "admin" and bool(user["is_active"]):
            is_demoting = role == "user"
            is_disabling = req.is_active is False
            is_expiring = (
                "account_expires_at" in fields_set
                and req.account_expires_at is not None
                and int(req.account_expires_at) <= int(time.time())
            )
            if (is_demoting or is_disabling or is_expiring) and not _is_user_expired(user) and _count_active_admins() <= 1:
                raise HTTPException(status_code=400, detail="至少需要保留一个启用中的管理员账号")
        update_kwargs: Dict[str, Any] = {
            "role": role,
            "password": password,
            "is_active": req.is_active,
        }
        if "account_expires_at" in fields_set:
            update_kwargs["account_expires_at"] = req.account_expires_at
        _update_user(user_id, **update_kwargs)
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
        return _list_openapi_access_logs(
            limit=limit,
            offset=offset,
            client_id=client_id,
            key_id=key_id,
            module_code=(module_code or "").strip(),
            status_code=status_code,
        )
