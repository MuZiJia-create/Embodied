# 运行环境说明

本目录用于 FastAPI 静态资源挂载。

- 若存在 `static/index.html`，根路由 `/` 会优先返回这里的首页。
- 若不存在，会继续尝试返回 `static/web.html`。
- 若仍不存在，系统最后才兼容回退到仓库根目录下的 `web.html`。
