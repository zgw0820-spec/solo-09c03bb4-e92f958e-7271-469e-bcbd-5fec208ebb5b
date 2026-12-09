#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
校准表归档 API 端到端自测（仅标准库）。

直接拉起 app/server.py（与 Docker 内同一入口），用临时 DATA_DIR 跑完整场景：
  1. 上传/下载/版号/校验和（原始字节、JSON 文本、base64、multipart、/api/v1 别名）
  2. 最新版正文损坏 -> 409 PENDING_REINSPECTION，且不回退上一版；其他探头正常
  3. 复检后上传新表 -> 恢复下发；旧损坏版的待复检历史保留
  4. 同步回收旧版 -> 正文删除、410、最新版保护
  5. 回收中 SIGKILL 强停 -> 重启后续做回收；新提交的 v25 与 P-PEND 待复检状态保留
  6. 半写 .part 在重启时被舍弃；再次重启幂等

用法: python3 scripts/selftest.py
退出码 0 全部通过；非 0 有失败。
"""

from __future__ import annotations

import base64
import hashlib
import http.client
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SERVER = ROOT / "app" / "server.py"

HOST = "127.0.0.1"
PORT = 0
DATA_DIR = None
PROC = None
LOG_FH = None

PASS = 0
FAIL = 0
FAILURES: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  \033[32mPASS\033[0m  {name}")
    else:
        FAIL += 1
        FAILURES.append(name)
        print(f"  \033[31mFAIL\033[0m  {name} -- {detail}")


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind((HOST, 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Resp:
    def __init__(self, status: int, headers, body: bytes):
        self.status = status
        self.headers = {k.lower(): v for k, v in headers}
        self.body = body

    def json(self):
        return json.loads(self.body.decode("utf-8"))

    def header(self, name: str, default=None):
        return self.headers.get(name.lower(), default)


def request(method: str, path: str, body=None, headers=None, timeout=30) -> Resp:
    conn = http.client.HTTPConnection(HOST, PORT, timeout=timeout)
    try:
        hdrs = dict(headers or {})
        if isinstance(body, (dict, list)):
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            hdrs.setdefault("Content-Type", "application/json; charset=utf-8")
        elif isinstance(body, str):
            data = body.encode("utf-8")
        else:
            data = body
        conn.request(method, path, body=data, headers=hdrs)
        resp = conn.getresponse()
        raw = resp.read()
        return Resp(resp.status, resp.getheaders(), raw)
    finally:
        conn.close()


def wait_health(deadline_s: float = 25.0) -> dict:
    deadline = time.time() + deadline_s
    last = None
    while time.time() < deadline:
        try:
            r = request("GET", "/healthz", timeout=3)
            if r.status == 200:
                return r.json()
            last = f"HTTP {r.status}: {r.body[:200]!r}"
        except Exception as exc:  # 服务还没起来
            last = repr(exc)
        time.sleep(0.25)
    raise RuntimeError(f"服务健康检查超时: {last}")


def start_server(data_dir: str, port: int):
    global PROC, LOG_FH, PORT
    PORT = port
    env = os.environ.copy()
    env.update({
        "DATA_DIR": data_dir,
        "HOST": HOST,
        "LISTEN_PORTS": str(port),
        "PYTHONUNBUFFERED": "1",
    })
    log_path = os.path.join(data_dir, "..", "server.log")
    LOG_FH = open(log_path, "ab", buffering=0)
    PROC = subprocess.Popen(
        [sys.executable, str(SERVER)],
        cwd=str(ROOT), env=env,
        stdout=LOG_FH, stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    return PROC


def kill_proc(proc, sig=signal.SIGKILL):
    if proc is None or proc.poll() is not None:
        return
    try:
        os.killpg(os.getpgid(proc.pid), sig)
    except ProcessLookupError:
        try:
            proc.kill()
        except Exception:
            pass
    try:
        proc.wait(timeout=15)
    except Exception:
        try:
            proc.kill()
        except Exception:
            pass


def read_manifest(data_dir: str) -> dict:
    with open(os.path.join(data_dir, "manifest.json"), "r", encoding="utf-8") as fh:
        return json.load(fh)


def corrupt_latest(data_dir: str, probe_id: str, version: int, offset: int = 20) -> str:
    """直接改写磁盘上最新版正文的一个字节，模拟正文损坏/位腐。"""
    man = read_manifest(data_dir)
    rel = man["probes"][probe_id]["versions"][str(version)]["file"]
    path = os.path.join(data_dir, rel)
    with open(path, "r+b") as fh:
        fh.seek(offset)
        old = fh.read(1)
        fh.seek(offset)
        fh.write(bytes([old[0] ^ 0xFF]))
    return path


def body_path_of(data_dir: str, probe_id: str, version: int) -> str:
    man = read_manifest(data_dir)
    rel = man["probes"][probe_id]["versions"][str(version)]["file"]
    return os.path.join(data_dir, rel)


def upload_raw(probe: str, data: bytes, ctype: str = "application/octet-stream",
               extra_headers=None, path_prefix: str = "") -> Resp:
    return request("POST", f"{path_prefix}/probes/{probe}/calibrations",
                   body=data, headers={"Content-Type": ctype, **(extra_headers or {})})


def main() -> int:
    global DATA_DIR
    tmp_root = tempfile.mkdtemp(prefix="cal-selftest-")
    DATA_DIR = os.path.join(tmp_root, "data")
    os.makedirs(DATA_DIR, exist_ok=True)
    port = free_port()
    proc = None
    proc2 = None
    proc3 = None
    try:
        print(f"[selftest] 临时数据目录: {DATA_DIR}")
        print(f"[selftest] 监听端口: {port}")
        proc = start_server(DATA_DIR, port)
        h = wait_health()
        check("健康检查 200/status=ok", h.get("status") == "ok", str(h))

        # --- 目录与 OpenAPI -------------------------------------------------
        r = request("GET", "/")
        cat = r.json()
        check("根目录返回 API 目录", r.status == 200 and "endpoints" in cat and len(cat["endpoints"]) >= 8)
        r = request("GET", "/openapi.json")
        check("OpenAPI 文档可获取", r.status == 200 and r.json().get("openapi", "").startswith("3."))
        r = request("GET", "/docs")
        check("HTML 文档可获取", r.status == 200 and "校准表".encode("utf-8") in r.body)

        # --- 1. P-001 两版上传/下载 -----------------------------------------
        body1 = b"# Pressure probe P-001 calibration v1\npoint,pressure_kPa,value\n0,0.0,0.000\n1,100.0,99.98\n"
        r = upload_raw("P-001", body1)
        j = r.json()
        check("上传 v1 返回 201", r.status == 201, f"{r.status} {r.body[:300]!r}")
        check("v1 版号=1 且 committed", j.get("version") == 1 and j.get("status") == "committed", str(j))
        check("v1 sha256 正确", j.get("sha256") == hashlib.sha256(body1).hexdigest())

        r = request("GET", "/probes/P-001/calibrations/latest")
        check("下载最新(v1) 正文一致", r.status == 200 and r.body == body1,
              f"status={r.status} len={len(r.body)}")
        check("下载响应头 X-Version/X-Sha256",
              r.header("x-version") == "1" and r.header("x-sha256") == hashlib.sha256(body1).hexdigest())

        r = request("GET", "/api/v1/probes/P-001/calibrations/latest")
        check("/api/v1 前缀别名可用", r.status == 200 and r.body == body1)
        r = request("GET", "/api/probes/P-001/calibrations/latest")
        check("/api 前缀别名可用", r.status == 200 and r.body == body1)

        body2 = body1 + b"# v2: extended range\n2,200.0,199.91\n3,300.0,300.02\n"
        r = upload_raw("P-001", body2)
        check("上传 v2 版号=2", r.status == 201 and r.json().get("version") == 2, r.body[:200])
        r = request("GET", "/probes/P-001/calibrations/latest")
        check("最新切换到 v2", r.status == 200 and r.body == body2 and r.header("x-version") == "2")
        r = request("GET", "/probes/P-001/calibrations/1")
        check("指定版本 v1 仍可下载且完好", r.status == 200 and r.body == body1)
        r = request("GET", "/probes/P-001/calibrations/v000002")
        check("v000002 写法可解析", r.status == 200 and r.body == body2)

        r = request("GET", "/probes/P-001/calibrations")
        vlist = r.json()
        check("版本清单含 2 版且 latest=2",
              r.status == 200 and vlist["latest_version"] == 2 and len(vlist["versions"]) == 2,
              str(vlist)[:300])
        r = request("GET", "/probes/P-001/status")
        st = r.json()
        check("P-001 状态 ready", st["distribution_status"] == "ready" and st["integrity"] == "ok", str(st))

        # 客户端校验和不符 -> 400，且不产生新版本
        r = upload_raw("P-001", b"whatever", extra_headers={"X-Checksum-Sha256": "0" * 64})
        check("错误客户端校验和被拒 400", r.status == 400 and r.json().get("code") == "checksum_mismatch",
              f"{r.status} {r.body[:200]}")
        r = request("GET", "/probes/P-001/calibrations")
        check("校验和失败未产生新版本", len(r.json()["versions"]) == 2)

        # --- JSON 文本 / base64 / multipart ---------------------------------
        jcontent = "P-JSON 校准表\n探头,点位,系数\nP-JSON,1,1.0001\n"
        r = request("POST", "/probes/P-JSON/calibrations",
                     body={"content": jcontent, "note": "json 上传"})
        check("JSON content 上传 201/v1", r.status == 201 and r.json().get("version") == 1, r.body[:200])
        r = request("GET", "/probes/P-JSON/calibrations/latest")
        check("JSON 文本正文往返一致（UTF-8 中文）", r.status == 200 and r.body == jcontent.encode("utf-8"),
              f"{r.status} {r.body[:80]!r}")

        bin_payload = bytes(range(256)) * 4
        r = request("POST", "/probes/P-B64/calibrations",
                     body={"content_base64": base64.b64encode(bin_payload).decode(),
                           "content_type": "application/octet-stream"})
        check("base64 二进制上传 201", r.status == 201 and r.json().get("version") == 1, r.body[:200])
        r = request("GET", "/probes/P-B64/calibrations/latest")
        check("base64 二进制往返一致", r.status == 200 and r.body == bin_payload)

        mp_file = b"id,point,cal\nMP-1,0,0.0\nMP-1,1,10.5\n"
        boundary = "----selftestboundary777"
        mp_body = (
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"note\"\r\n\r\n"
            f"multipart note\r\n"
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"mp.csv\"\r\n"
            f"Content-Type: text/csv\r\n\r\n"
        ).encode() + mp_file + f"\r\n--{boundary}--\r\n".encode()
        r = request("POST", "/probes/P-MP/calibrations", body=mp_body,
                    headers={"Content-Type": f"multipart/form-data; boundary={boundary}"})
        check("multipart 上传 201", r.status == 201 and r.json().get("version") == 1, r.body[:300])
        r = request("GET", "/probes/P-MP/calibrations/latest")
        check("multipart 文件正文与类型保留",
              r.status == 200 and r.body == mp_file and r.header("content-type", "").startswith("text/csv"),
              f"{r.status} ct={r.header('content-type')}")

        # 中文探头号（原始 UTF-8 路径）
        cn_body = "中文探头校准\n".encode("utf-8")
        r = request("POST", "/probes/%E4%B8%AD%E6%96%87%E6%8E%A2%E5%A4%B4/calibrations", body=cn_body)
        check("URL 编码中文探头号上传", r.status == 201 and r.json().get("probe_id") == "中文探头", r.body[:200])
        r = request("GET", "/probes/%E4%B8%AD%E6%96%87%E6%8E%A2%E5%A4%B4/calibrations/latest")
        check("中文探头号下载往返", r.status == 200 and r.body == cn_body)

        # 全局路径 / query 别名
        r = request("POST", "/calibrations", body={"probe_id": "P-GLOBAL", "content": "global json\n"})
        check("POST /calibrations（JSON 内 probe_id）上传",
              r.status == 201 and r.json().get("version") == 1, r.body[:200])
        r = request("POST", "/calibrations?probe_id=P-GLOBAL2", body=b"global raw\n",
                    headers={"Content-Type": "application/octet-stream"})
        check("POST /calibrations?probe_id 原始流上传",
              r.status == 201 and r.json().get("probe_id") == "P-GLOBAL2", r.body[:200])
        r = request("GET", "/calibrations/P-GLOBAL/latest")
        check("GET /calibrations/{probe}/latest 别名下载", r.status == 200 and r.body == b"global json\n",
              f"{r.status}")
        r = request("GET", "/api/v1/calibrations/latest?probe_id=P-GLOBAL2")
        check("GET /api/v1/calibrations/latest?probe_id 别名下载",
              r.status == 200 and r.body == b"global raw\n", f"{r.status}")
        r = request("GET", "/calibrations/P-GLOBAL/status")
        check("GET /calibrations/{probe}/status 别名",
              r.status == 200 and r.json()["distribution_status"] == "ready")

        # --- 2. 损坏最新版 -> 待复检，不回退 ---------------------------------
        corrupt_latest(DATA_DIR, "P-001", 2, offset=24)
        r = request("GET", "/probes/P-001/calibrations/latest")
        check("损坏最新版下载返回 409", r.status == 409, f"status={r.status}")
        pj = r.json()
        check("409 携带 PENDING_REINSPECTION/待复检",
              pj.get("code") == "PENDING_REINSPECTION" and
              pj.get("review_status") == "pending_reinspection" and pj.get("version") == 2,
              str(pj)[:300])
        check("响应头 X-Review-Status=pending_reinspection",
              r.header("x-review-status") == "pending_reinspection")
        r = request("GET", "/probes/P-001/status")
        st = r.json()
        check("状态接口报告 pending_reinspection/corrupt",
              r.status == 200 and st["distribution_status"] == "pending_reinspection" and
              st["integrity"] == "corrupt", str(st))
        r = request("GET", "/probes")
        plist = {p["probe_id"]: p for p in r.json()["probes"]}
        check("探头总览中 P-001 为待复检",
              plist["P-001"]["distribution_status"] == "pending_reinspection", str(plist.get("P-001")))
        r = request("GET", "/probes/P-001/calibrations/1")
        check("上一版 v1 仍完好可下载", r.status == 200 and r.body == body1)
        r = request("GET", "/probes/P-001/calibrations/latest")
        check("最新接口绝不回退 v1（仍 409 且非 v1 内容）",
              r.status == 409 and r.body != body1)
        r = request("GET", "/probes/P-001/calibrations/latest?meta=1")
        check("?meta=1 返回 200 状态 JSON",
              r.status == 200 and r.json()["distribution_status"] == "pending_reinspection")

        # --- 3. 其他探头照常读写 --------------------------------------------
        body_p2 = b"P-002 independent table\n" * 12
        r = upload_raw("P-002", body_p2)
        check("损坏事件期间 P-002 上传正常", r.status == 201 and r.json()["version"] == 1, r.body[:200])
        r = request("GET", "/probes/P-002/calibrations/latest")
        check("P-002 下载正常且 ready", r.status == 200 and r.body == body_p2)
        r = request("GET", "/probes/P-002/status")
        check("P-002 状态 ready（隔离性）", r.json()["distribution_status"] == "ready")

        # --- 4. 复检后提交新表 -> 恢复 ---------------------------------------
        body3 = b"# P-001 re-inspected calibration v3\n" + b"fresh calibrated points\n" * 12
        r = upload_raw("P-001", body3)
        check("复检后新表 v3 提交 201", r.status == 201 and r.json()["version"] == 3, r.body[:200])
        r = request("GET", "/probes/P-001/calibrations/latest")
        check("v3 下发恢复（正文一致、X-Integrity ok）",
              r.status == 200 and r.body == body3 and r.header("x-integrity") == "ok",
              f"{r.status}")
        r = request("GET", "/probes/P-001/status")
        check("P-001 分布状态恢复 ready", r.json()["distribution_status"] == "ready")
        r = request("GET", "/probes/P-001/calibrations")
        vers = {v["version"]: v for v in r.json()["versions"]}
        check("旧损坏 v2 的待复检历史保留",
              vers[2]["review_status"] == "pending_reinspection" and vers[2]["integrity"] == "corrupt",
              str(vers.get(2)))

        # --- 5. 同步回收旧版 -------------------------------------------------
        r = request("POST", "/probes/P-001/reclaim", body={"keep": 1})
        rj = r.json()
        reclaimed_versions = sorted(x["version"] for x in rj.get("reclaimed", []))
        check("同步回收 keep=1 返回 200", r.status == 200, f"{r.status} {r.body[:300]}")
        check("回收目标为 v1/v2（保留最新 v3）", reclaimed_versions == [1, 2], str(reclaimed_versions))
        check("回收报告释放字节数 > 0", rj.get("freed_bytes", 0) > 0, str(rj.get("freed_bytes")))
        r = request("GET", "/probes/P-001/calibrations/1")
        check("回收后 v1 下载 -> 410", r.status == 410 and r.json().get("code") == "VERSION_RECLAIMED",
              f"{r.status}")
        r = request("GET", "/probes/P-001/calibrations/2")
        check("回收后 v2 下载 -> 410", r.status == 410)
        r = request("GET", "/probes/P-001/calibrations/latest")
        check("回收不影响最新 v3 下发", r.status == 200 and r.body == body3)
        check("v1/v2 正文文件已从磁盘删除",
              not os.path.exists(body_path_of(DATA_DIR, "P-001", 1)) and
              not os.path.exists(body_path_of(DATA_DIR, "P-001", 2)) and
              os.path.exists(body_path_of(DATA_DIR, "P-001", 3)))
        r = request("DELETE", "/probes/P-001/calibrations/3")
        check("删除最新版被保护 -> 409", r.status == 409 and r.json().get("code") == "latest_version_protected",
              f"{r.status} {r.body[:200]}")
        r = request("DELETE", "/probes/P-001/calibrations/99")
        check("删除不存在版本 -> 404", r.status == 404)
        r = request("POST", "/probes/P-001/reclaim", body={"keep": 1})
        check("再次回收无目标时幂等返回", r.status == 200 and r.json().get("status") == "nothing_to_reclaim",
              r.body[:200])

        # 显式 versions 回收 + 单版本 DELETE（P-002 有 v1，先造 v2）
        b_p2_v2 = body_p2 + b"v2-old\n"
        upload_raw("P-002", b_p2_v2)
        r = request("DELETE", "/probes/P-002/calibrations/1")
        check("DELETE 单旧版 v1 回收 200", r.status == 200 and r.json()["reclaimed"][0]["version"] == 1,
              r.body[:200])
        r = request("GET", "/probes/P-002/calibrations/1")
        check("P-002 v1 已 410，最新 v2 正常",
              r.status == 410 and request("GET", "/probes/P-002/calibrations/latest").body == b_p2_v2)

        # 全局 POST /reclaim：probe_id 放在 JSON 体内
        r1 = upload_raw("P-REC", b"rec v1 body\n")
        r2 = upload_raw("P-REC", b"rec v2 body\n")
        check("P-REC 两版准备", r1.status == 201 and r2.status == 201, f"{r1.status}/{r2.status}")
        r = request("POST", "/reclaim", body={"probe_id": "P-REC", "keep": 1})
        check("POST /reclaim（JSON 内 probe_id）回收 v1",
              r.status == 200 and sorted(x["version"] for x in r.json().get("reclaimed", [])) == [1],
              r.body[:250])
        r = request("GET", "/probes/P-REC/calibrations/latest")
        check("P-REC 最新 v2 回收后仍可下载", r.status == 200 and r.body == b"rec v2 body\n")

        # 两个作业选中同一版：释放量只归实际删除它的作业
        dup_body = b"P-DUP v1 body 1234567890\n"
        upload_raw("P-DUP", dup_body)
        upload_raw("P-DUP", b"P-DUP v2 body\n")
        r = request("POST", "/probes/P-DUP/reclaim", body={"versions": [1]})
        j1 = r.json()
        check("第一个作业删除 v1 并计入释放量",
              r.status == 200 and j1.get("freed_bytes") == len(dup_body), str(j1)[:250])
        r = request("POST", "/probes/P-DUP/reclaim", body={"versions": [1]})
        j2 = r.json()
        j2_result = ((j2.get("targets") or [{}])[0].get("result") or {})
        check("第二个作业选中同一版但释放量记 0（already_reclaimed）",
              r.status == 200 and j2.get("freed_bytes") == 0 and
              (j2.get("reclaimed") or [{}])[0].get("freed_bytes") == 0 and
              j2_result.get("status") == "already_reclaimed" and
              j2_result.get("freed_bytes") == 0,
              str(j2)[:250])

        # 开始处理该版时正文已缺失 -> 释放量记 0
        upload_raw("P-GONE", b"P-GONE v1 body\n")
        upload_raw("P-GONE", b"P-GONE v2 body\n")
        os.unlink(body_path_of(DATA_DIR, "P-GONE", 1))  # 带外删除正文，模拟已缺失
        r = request("POST", "/probes/P-GONE/reclaim", body={"keep": 1})
        jg = r.json()
        check("正文已缺失的版回收释放量记 0",
              r.status == 200 and jg.get("freed_bytes") == 0 and
              (jg.get("reclaimed") or [{}])[0].get("freed_bytes") == 0, str(jg)[:250])
        r = request("GET", "/probes/P-GONE/calibrations/1")
        check("缺失正文版回收后 -> 410", r.status == 410)
        r = request("GET", "/probes/P-GONE/calibrations/latest")
        check("P-GONE 最新 v2 不受影响", r.status == 200 and r.body == b"P-GONE v2 body\n")

        # --- 6. 回收中强停 + 重启恢复（核心场景） ----------------------------
        print("\n[selftest] === 回收中 SIGKILL 场景 ===")
        crash_bodies: dict[int, bytes] = {}
        for i in range(1, 25):
            b = f"P-CRASH calibration table version {i:02d} line\n".encode("utf-8") * 900
            crash_bodies[i] = b
            r = upload_raw("P-CRASH", b)
            if not (r.status == 201 and r.json().get("version") == i):
                check(f"P-CRASH 上传 v{i}", False, f"{r.status} {r.body[:150]}")
                break
        check("P-CRASH 24 个历史版本全部提交", len(crash_bodies) == 24)

        pp1 = b"P-PEND intact previous version body\n" * 20
        pp2 = b"P-PEND latest version that will be corrupted! " + b"Z" * 220
        r = upload_raw("P-PEND", pp1)
        check("P-PEND v1 提交", r.status == 201 and r.json()["version"] == 1, r.body[:150])
        r = upload_raw("P-PEND", pp2)
        check("P-PEND v2 提交", r.status == 201 and r.json()["version"] == 2, r.body[:150])
        corrupt_latest(DATA_DIR, "P-PEND", 2, offset=60)
        r = request("GET", "/probes/P-PEND/calibrations/latest")
        check("P-PEND 损坏确认 409 待复检", r.status == 409 and
              r.json().get("review_status") == "pending_reinspection", r.body[:200])

        # 模拟重启时应被舍弃的半写表
        stale_dir = os.path.join(DATA_DIR, "probes", "P-CRASH", "staging")
        os.makedirs(stale_dir, exist_ok=True)
        stale_part = os.path.join(stale_dir, "upload-stale-halfwrite.part")
        with open(stale_part, "wb") as fh:
            fh.write(b"half-written calibration bytes never committed")

        # 后台回收 P-CRASH：keep=1 选中 v1..v23（v24 为当时最新），每目标延迟 120ms
        r = request("POST", "/probes/P-CRASH/reclaim",
                     body={"keep": 1, "async": True, "step_delay_ms": 120})
        jr = r.json()
        check("异步回收返回 202 + job_id", r.status == 202 and bool(jr.get("job_id")), r.body[:250])
        job_id = jr.get("job_id")
        check("回收目标包含 v1..v23", jr.get("targets") == list(range(1, 24)), str(jr.get("targets")))

        # 另一探头 P-CRASH2：两个后台作业选中同一批版本，验证跨强停的释放量归属
        dup2_bodies: dict[int, bytes] = {}
        for i in range(1, 7):
            b = f"P-CRASH2 calibration body version {i}\n".encode("utf-8") * 300
            dup2_bodies[i] = b
            upload_raw("P-CRASH2", b)
        r = request("POST", "/probes/P-CRASH2/reclaim",
                     body={"versions": [1, 2, 3, 4, 5], "async": True, "step_delay_ms": 150})
        job_a = r.json().get("job_id")
        r = request("POST", "/probes/P-CRASH2/reclaim",
                     body={"versions": [1, 2, 3, 4, 5], "async": True, "step_delay_ms": 150})
        job_b = r.json().get("job_id")
        check("两个作业同时选中 P-CRASH2 同一批版本", bool(job_a) and bool(job_b) and job_a != job_b)

        time.sleep(0.7)  # 让 worker 处理若干目标（约 4~6 个）

        # 回收进行中提交「已提交的新表」v25
        body25 = b"P-CRASH NEW committed table during reclaim v25\n" * 120
        t0 = time.time()
        r = upload_raw("P-CRASH", body25)
        dt = time.time() - t0
        check("回收期间提交新表 v25 成功（不被回收阻塞）",
              r.status == 201 and r.json().get("version") == 25, f"{r.status} {r.body[:200]}")
        check("新表提交响应迅速（<10s）", dt < 10, f"elapsed={dt:.2f}s")

        # 回收期间另一探头待复检状态仍可查
        r = request("GET", "/probes/P-PEND/status")
        check("回收期间 P-PEND 待复检状态可读", r.json()["distribution_status"] == "pending_reinspection")

        # 强停（SIGKILL，模拟断电/ docker compose kill）
        print("[selftest] 发送 SIGKILL 强停服务...")
        kill_proc(proc, signal.SIGKILL)
        proc = None
        time.sleep(0.5)

        # 同一份 DATA_DIR 重新启动
        proc2 = start_server(DATA_DIR, port)
        h2 = wait_health()
        rep = h2.get("recovery", {})
        print(f"[selftest] 重启恢复报告: {json.dumps(rep, ensure_ascii=False)}")
        check("重启后服务健康", h2.get("status") == "ok")
        check("恢复时清理了半写 .part", rep.get("staging_files_removed", 0) >= 1, str(rep))
        check("恢复时续做了回收目标", rep.get("reclaim_targets_finished", 0) >= 1, str(rep))
        check("恢复时回收作业被标记 recovered", rep.get("jobs_recovered", 0) >= 1, str(rep))
        check("P-PEND 被重建为待复检", "P-PEND" in rep.get("latest_pending", []), str(rep.get("latest_pending")))

        # 已提交新表保留且可下载
        r = request("GET", "/probes/P-CRASH/calibrations/latest")
        check("强停重启后 P-CRASH 最新为新提交的 v25 且正文一致",
              r.status == 200 and r.body == body25 and r.header("x-version") == "25",
              f"status={r.status} ver={r.header('x-version')} len={len(r.body)}")
        r = request("GET", "/probes/P-CRASH/status")
        check("P-CRASH 重启后状态 ready", r.json()["distribution_status"] == "ready", r.body[:200])

        # 作业最终一致：所有目标 done，作业 completed/recovered
        r = request("GET", f"/jobs/{job_id}")
        job = r.json().get("job", {})
        states = [t.get("state") for t in job.get("targets", [])]
        check("回收作业查询 200", r.status == 200)
        check("作业状态为 completed/recovered", job.get("status") in ("completed", "recovered"),
              str(job.get("status")))
        check("全部回收目标 done", all(s == "done" for s in states) and len(states) == 23, str(states))

        # 释放量必须与实际删除一致：v1..v23 正文删除前长度之和（漏算/重复计入都算失败）
        expected_freed = sum(len(crash_bodies[i]) for i in range(1, 24))
        check("作业 freed_bytes 等于 v1..v23 正文长度之和（含强停前刚删的那版）",
              job.get("freed_bytes") == expected_freed,
              f"freed_bytes={job.get('freed_bytes')} expected={expected_freed}")
        per_target = {int(t["version"]): t for t in job.get("targets", [])}
        bad = {i: (per_target.get(i) or {}).get("result") for i in range(1, 24)
               if ((per_target.get(i) or {}).get("result") or {}).get("freed_bytes")
               != len(crash_bodies[i])}
        check("逐版结果 result.freed_bytes 与各版删除前长度一致", not bad, str(bad)[:300])
        rec_map = {int(x["version"]): x for x in job.get("reclaimed", [])}
        check("job.reclaimed 覆盖全部 23 个目标且释放量一致",
              len(rec_map) == 23 and
              all(rec_map[i]["freed_bytes"] == len(crash_bodies[i]) for i in range(1, 24)),
              f"n={len(rec_map)}")

        # 两个作业选中同一版（跨强停）：每版释放量只归实际删除它的作业，总额不重复
        ra = request("GET", f"/jobs/{job_a}").json().get("job", {})
        rb = request("GET", f"/jobs/{job_b}").json().get("job", {})
        fa = {int(x["version"]): int(x.get("freed_bytes", 0)) for x in ra.get("reclaimed", [])}
        fb = {int(x["version"]): int(x.get("freed_bytes", 0)) for x in rb.get("reclaimed", [])}
        dup2_expected = sum(len(dup2_bodies[i]) for i in range(1, 6))
        check("两个竞争作业状态均为 completed/recovered",
              ra.get("status") in ("completed", "recovered") and
              rb.get("status") in ("completed", "recovered"),
              f"{ra.get('status')}/{rb.get('status')}")
        check("两个竞争作业目标全部 done",
              all(t.get("state") == "done" for t in ra.get("targets", [])) and
              all(t.get("state") == "done" for t in rb.get("targets", [])))
        check("同一版只归一个作业（每版恰一个作业计入其删除前长度）",
              all(sorted([fa.get(i, 0), fb.get(i, 0)]) == [0, len(dup2_bodies[i])]
                  for i in range(1, 6)),
              f"A={fa} B={fb}")
        check("两个作业 freed_bytes 之和等于实际删除总量（不重复计入）",
              int(ra.get("freed_bytes", 0)) + int(rb.get("freed_bytes", 0)) == dup2_expected,
              f"A={ra.get('freed_bytes')} B={rb.get('freed_bytes')} expected={dup2_expected}")

        # 旧版确实被回收（恢复续做完成）
        r = request("GET", "/probes/P-CRASH/calibrations/1")
        check("重启续做后 v1 -> 410", r.status == 410, f"{r.status}")
        r = request("GET", "/probes/P-CRASH/calibrations/23")
        check("重启续做后 v23 -> 410", r.status == 410, f"{r.status}")
        r = request("GET", "/probes/P-CRASH/calibrations/24")
        check("作业选中时保留的 v24 正文仍完好", r.status == 200 and r.body == crash_bodies[24],
              f"{r.status}")
        check("半写文件确实已从磁盘消失", not os.path.exists(stale_part))
        # 不应残留 reclaiming 状态
        man = read_manifest(DATA_DIR)
        stuck = [(p, v) for p, rec in man["probes"].items()
                 for v, e in rec["versions"].items() if e.get("lifecycle") == "reclaiming"]
        check("manifest 中无卡住的 reclaiming 条目", stuck == [], str(stuck[:5]))

        # 待复检状态跨强停保留
        r = request("GET", "/probes/P-PEND/calibrations/latest")
        check("强停重启后 P-PEND 最新仍报待复检 409",
              r.status == 409 and r.json().get("review_status") == "pending_reinspection",
              f"{r.status} {r.body[:200]}")
        r = request("GET", "/probes/P-PEND/status")
        check("强停重启后 P-PEND status=pending_reinspection",
              r.json()["distribution_status"] == "pending_reinspection")
        # 其他探头历史数据完好
        r = request("GET", "/probes/P-001/calibrations/latest")
        check("P-001 v3 跨强停完好", r.status == 200 and r.body == body3)
        r = request("GET", "/probes/P-002/calibrations/latest")
        check("P-002 最新 v2 跨强停完好", r.status == 200 and r.body == b_p2_v2)
        r = request("GET", "/probes/P-JSON/calibrations/latest")
        check("P-JSON 跨强停完好", r.status == 200 and r.body == jcontent.encode())

        # 重启后仍可正常上传（新表恢复链路在崩溃恢复后可用）
        body_after = b"after restart upload ok\n" * 5
        r = upload_raw("P-CRASH", body_after)
        check("重启后上传 v26 成功", r.status == 201 and r.json().get("version") == 26, r.body[:200])
        r = request("GET", "/probes/P-CRASH/calibrations/latest")
        check("重启后新上传 v26 可下载", r.status == 200 and r.body == body_after)

        # --- 7. 再做一次优雅 SIGTERM 重启，验证幂等 -------------------------
        print("[selftest] 发送 SIGTERM 优雅重启...")
        kill_proc(proc2, signal.SIGTERM)
        proc2 = None
        time.sleep(0.5)
        proc3 = start_server(DATA_DIR, port)
        h3 = wait_health()
        check("第二次重启健康", h3.get("status") == "ok")
        r = request("GET", "/probes/P-CRASH/calibrations/latest")
        check("第二次重启后 v26 仍在", r.status == 200 and r.body == body_after and
              r.header("x-version") == "26")
        r = request("GET", "/probes/P-PEND/calibrations/latest")
        check("第二次重启后待复检状态仍在", r.status == 409)
        # 回收作业列表可查
        r = request("GET", "/reclaims")
        check("回收作业列表含本次作业", r.status == 200 and any(j["id"] == job_id for j in r.json()["jobs"]))
        # 二次重启后释放量既不漏记也不重复计入
        r = request("GET", f"/jobs/{job_id}")
        job3 = r.json().get("job", {})
        check("二次重启后作业 freed_bytes 保持不变（不重复计入）",
              job3.get("freed_bytes") == expected_freed,
              f"freed_bytes={job3.get('freed_bytes')} expected={expected_freed}")
        check("二次重启后逐版结果仍全部 done",
              all(t.get("state") == "done" for t in job3.get("targets", [])))
        ra3 = request("GET", f"/jobs/{job_a}").json().get("job", {})
        rb3 = request("GET", f"/jobs/{job_b}").json().get("job", {})
        check("二次重启后两个竞争作业 freed_bytes 之和仍等于实际删除总量",
              int(ra3.get("freed_bytes", 0)) + int(rb3.get("freed_bytes", 0)) == dup2_expected,
              f"A={ra3.get('freed_bytes')} B={rb3.get('freed_bytes')} expected={dup2_expected}")
        kill_proc(proc3, signal.SIGTERM)
        proc3 = None

    except Exception as exc:
        traceback.print_exc()
        check("自测过程无未捕获异常", False, repr(exc))
        try:
            if LOG_FH:
                LOG_FH.flush()
                log_path = os.path.join(DATA_DIR, "..", "server.log")
                print("\n----- server.log 尾部 -----")
                with open(log_path, "rb") as fh:
                    tail = fh.read()[-4000:].decode("utf-8", errors="replace")
                print(tail)
        except Exception:
            pass
    finally:
        kill_proc(proc)
        kill_proc(proc2)
        kill_proc(proc3)
        if LOG_FH:
            LOG_FH.close()
        # 保留数据目录便于排查；打印路径
        print(f"\n[selftest] 数据目录保留在: {tmp_root}")
        print(f"[selftest] 结果: {PASS} passed, {FAIL} failed")
        if FAIL:
            print("[selftest] 失败项:")
            for n in FAILURES:
                print(f"  - {n}")
        if os.environ.get("SELFTEST_KEEP_DATA") != "1":
            shutil.rmtree(tmp_root, ignore_errors=True)
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
