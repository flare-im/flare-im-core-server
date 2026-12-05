#!/usr/bin/env bash
# 指标出口门禁：构造了 metrics 结构的服务，必须真的把 /metrics 暴露出来。
#
# 网关踩过这个坑：AccessGatewayMetrics 九个字段都注册进了全局 REGISTRY，
# wire.rs 还打了一句 "Prometheus metrics initialized" 的日志，
# 但**从没调用 serve_prometheus_metrics** —— 指标有人写、有人注册，
# 就是没有任何出口，整个网关侧观测面无处可读，而且日志看着像一切正常。
#
# 判据一：某个服务 crate 里出现 `XxxMetrics::new()`，就必须能找到出口——
# 直接调用 `serve_prometheus_metrics`，或经共享运行时 `attach_metrics_endpoint` /
# `background_runtime_for::<..>(config.metrics.as_ref())` 挂载，或 `ImServiceRuntimePlan::for_service` 建计划
# （按 `[services.<name>.metrics]` 填出口）再调 `.service_runtime()`（挂上 /metrics）。
# 判据二：config/services 下每个服务都通过 services.<name>.metrics.listen 声明指标端口，端口互不冲突，
# 且 deploy/prometheus.yml 恰好为每个端口配置了抓取目标——端口表漂移同样会让面板无数。
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

python3 - "$ROOT" <<'PY'
import pathlib, re, sys, tomllib

root = pathlib.Path(sys.argv[1])
bad, checked = [], 0

# 按 Cargo.toml 找出全部 crate，不要靠猜目录层级——
# 第一版只扫顶层 */src，把 flare-signaling/gateway 这类两层目录全漏了，
# 结果"只检查了 1 个服务"却报绿。门禁扫不到东西比报错更危险。
for manifest in sorted(root.rglob("Cargo.toml")):
    if "/target/" in str(manifest):
        continue
    src = manifest.parent / "src"
    if not (src / "main.rs").is_file():
        continue

    files = [p for p in src.rglob("*.rs") if "/target/" not in str(p)]
    if not files:
        continue
    # ⚠️ 必须剥掉注释再判：注释里提到 serve_prometheus_metrics 就能把门禁骗过去
    #    （我自己写的那句"没有像 ingest 那样起 serve_prometheus_metrics"就干过这事，
    #    移除了真实调用后门禁照样报绿）。判据只认真实代码。
    def strip_comments(text):
        out = []
        for line in text.splitlines():
            stripped = line.lstrip()
            if stripped.startswith("//"):
                continue
            out.append(line.split("//")[0] if "//" in line else line)
        return "\n".join(out)

    blob = "\n".join(strip_comments(p.read_text(errors="replace")) for p in files)

    # 只看真正构造了 metrics 结构的服务
    if not re.search(r'\b\w*Metrics::new\(\)', blob):
        continue
    checked += 1
    name = str(manifest.parent.relative_to(root))
    direct = re.search(r'\b(?:serve_prometheus_metrics|attach_metrics_endpoint(?:_with_readiness)?)\s*\(', blob)
    configured_metrics = r'\b\w+(?:\.\w+)*\.metrics\.as_ref\(\)'
    section_type = r'::<\s*(?:\w+::)*\w+\s*,?\s*>'
    background = re.search(rf'\bbackground_runtime_for{section_type}\(\s*{configured_metrics}\s*,?\s*\)', blob)
    plans = re.findall(
        rf'\blet\s+(\w+)\s*=\s*(?:\w+::)*ImServiceRuntimePlan::for_service{section_type}'
        rf'\([^;]*?{configured_metrics}\s*,?\s*\)',
        blob,
    )
    via_plan = any(re.search(rf'\b{plan}\.service_runtime\(\)', blob) for plan in plans)
    if not (direct or background or via_plan):
        bad.append(name)

if bad:
    for c in bad:
        print(f"  ✗ {c} —— 构造了 metrics 却没有调用 serve_prometheus_metrics", file=sys.stderr)
    print("", file=sys.stderr)
    print("指标注册了但没有出口，等于没有观测——而且日志看着像一切正常。", file=sys.stderr)
    print("经共享运行时 attach_metrics_endpoint 挂载，或在启动任务里调用 serve_prometheus_metrics。", file=sys.stderr)
    raise SystemExit(1)

print(f"✓ 构造 metrics 的 {checked} 个服务都暴露了 /metrics")

# ── 判据二：端口表 ──
ports, missing = {}, []
for path in sorted((root / "config/services").glob("*.toml")):
    with path.open("rb") as file:
        sections = tomllib.load(file)["services"]
    for service, section in sections.items():
        listen = section.get("metrics", {}).get("listen", "")
        port = listen.rpartition(":")[2]
        if not port.isascii() or not port.isdecimal() or not 0 < int(port) <= 65535:
            missing.append(service)
        else:
            ports.setdefault(int(port), []).append(service)

problems = [f"{name} 没有声明指标端口" for name in missing]
problems += [f"端口 {port} 被 {', '.join(names)} 同时使用" for port, names in ports.items() if len(names) > 1]
scrape = (root / "deploy/prometheus.yml").read_text(errors="replace")
scraped = {int(port) for port in re.findall(r"targets:\s*\['[a-z0-9-]+:(\d+)'\]", scrape)}
problems += [f"deploy/prometheus.yml 缺少 {', '.join(ports[port])} 的抓取目标 :{port}"
             for port in sorted(set(ports) - scraped)]
problems += [f"deploy/prometheus.yml 抓取了没有服务声明的端口 :{port}"
             for port in sorted(scraped - set(ports)) if 19180 <= port < 19300]
if problems:
    for problem in problems:
        print(f"  ✗ {problem}", file=sys.stderr)
    raise SystemExit(1)
print(f"✓ {sum(len(v) for v in ports.values())} 个服务的指标端口唯一且都在 prometheus.yml 中抓取")
PY
