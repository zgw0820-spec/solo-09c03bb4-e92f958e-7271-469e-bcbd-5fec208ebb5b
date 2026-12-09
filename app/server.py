#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
离线检定站 · 压力探头校准表归档 API（单实例）

职责
----
* 按探头号上传校准表：先写 staging 半写文件并落盘 fsync，提交时原子改名到
  bodies/ 并原子更新 manifest.json，成功后返回单调递增版号。
* 检测台下载某探头「最新已提交」的校准表；下载前校验正文 SHA-256。
* 最新已提交表正文损坏/缺失时，即使上一版完好，也返回 409 并标记该版
  pending_reinspection（待复检），绝不自动回退旧版下发。
* 重启恢复：删除 staging 中尚未提交的半写表、回收崩溃在回收流程中的旧版、
  清理孤儿正文、重新校验每个探头的最新版并重建待复检状态。
* 检定员回收旧版磁盘占用：回收意图先持久化到 jobs/ 与 manifest（reclaiming），
  并随意图落盘删除前文件长度（reclaim_freed_bytes，正文已缺失记 0）与归属作业
  （reclaim_job），再 unlink 正文、再把版本置为 reclaimed；流程可在后台执行，
  期间上传不受阻塞；强停后重启由 recover() 幂等续做，逐版结果与 freed_bytes
  按落盘依据补记到实际删除它的作业，不漏记、不重复计入，
  已提交新表与待复检状态均保留。

仅使用 Python 标准库，容器内无需 pip 安装任何依赖。
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import signal
import sys
import threading
import time
import traceback
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

SCHEMA_VERSION = 1
SERVICE_NAME = "pressure-probe-calibration-archive"
SERVICE_VERSION = "1.0.0"

DEFAULT_MAX_UPLOAD_BYTES = 128 * 1024 * 1024  # 单表上限 128 MiB
CHUNK = 64 * 1024

# 待复检 / 正常 / 已回收 等状态常量
REVIEW_READY = "ready"
REVIEW_PENDING = "pending_reinspection"
LIFECYCLE_COMMITTED = "committed"
LIFECYCLE_RECLAIMING = "reclaiming"
LIFECYCLE_RECLAIMED = "reclaimed"


# --------------------------------------------------------------------------- #
# 基础工具
# --------------------------------------------------------------------------- #

def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def fsync_dir(path: str) -> None:
    """fsync 目录，保证目录项（rename/unlink）落盘。"""
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def atomic_write_json(path: str, obj) -> None:
    """原子写 JSON：同目录临时文件 + fsync + os.replace + fsync 目录。"""
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    tmp = path + ".tmp"
    payload = json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=False).encode("utf-8")
    with open(tmp, "wb") as fh:
        fh.write(payload)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)
    fsync_dir(directory)


def sha256_file(path: str) -> tuple[str, int]:
    h = hashlib.sha256()
    size = 0
    with open(path, "rb") as fh:
        while True:
            block = fh.read(CHUNK)
            if not block:
                break
            h.update(block)
            size += len(block)
    return h.hexdigest(), size


def safe_probe_dirname(probe_id: str) -> str:
    """探头号 -> 可安全用作目录名的片段；不合法字符做哈希转义。"""
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._\-]{0,63}", probe_id):
        return probe_id
    return "p-" + hashlib.sha256(probe_id.encode("utf-8")).hexdigest()[:16]


def parse_version_token(token: str):
    """接受 1 / v1 / V000001；无法解析返回 None。"""
    if token is None:
        return None
    m = re.fullmatch(r"[vV]?0*(\d+)", str(token).strip())
    if not m:
        return None
    return int(m.group(1))


class HttpError(Exception):
    def __init__(self, status: int, code: str, message: str, extra: dict | None = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.extra = extra or {}


class LatestProtected(HttpError):
    def __init__(self, probe_id: str, version: int):
        super().__init__(
            409,
            "latest_version_protected",
            f"探头 {probe_id} 的最新版 v{version} 不允许回收；请先上传新表使旧版成为历史版本。",
            {"probe_id": probe_id, "version": version},
        )


# --------------------------------------------------------------------------- #
# 存储层：manifest + 正文文件 + 回收日志
# --------------------------------------------------------------------------- #

class Store:
    def __init__(self, data_dir: str):
        self.data_dir = os.path.abspath(data_dir)
        self.manifest_path = os.path.join(self.data_dir, "manifest.json")
        self.jobs_dir = os.path.join(self.data_dir, "jobs")
        self.probes_dir = os.path.join(self.data_dir, "probes")
        self.lock = threading.RLock()
        self.instance_id = uuid.uuid4().hex[:12]
        self.manifest: dict = {
            "schema": SCHEMA_VERSION,
            "service": SERVICE_NAME,
            "instance_id": self.instance_id,
            "updated_at": now_iso(),
            "probes": {},
        }
        self.recovery_report: dict = {}

    # ---- 路径 ------------------------------------------------------------- #

    def probe_root(self, probe_id: str) -> str:
        return os.path.join(self.probes_dir, safe_probe_dirname(probe_id))

    def bodies_dir(self, probe_id: str) -> str:
        return os.path.join(self.probe_root(probe_id), "bodies")

    def staging_dir(self, probe_id: str) -> str:
        return os.path.join(self.probe_root(probe_id), "staging")

    def body_rel_path(self, probe_id: str, version: int) -> str:
        return os.path.join("probes", safe_probe_dirname(probe_id), "bodies", f"v{version:06d}.cal")

    def body_abs_path(self, rel_path: str) -> str:
        return os.path.join(self.data_dir, rel_path)

    def job_path(self, job_id: str) -> str:
        return os.path.join(self.jobs_dir, f"{job_id}.json")

    # ---- 启动 / 恢复 ------------------------------------------------------- #

    def initialize(self) -> None:
        os.makedirs(self.data_dir, exist_ok=True)
        os.makedirs(self.jobs_dir, exist_ok=True)
        os.makedirs(self.probes_dir, exist_ok=True)

    def _load_manifest_locked(self) -> None:
        if not os.path.exists(self.manifest_path):
            return
        try:
            with open(self.manifest_path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
        except Exception as exc:  # 原子替换保证不会出现半文件；这里仅兜底
            backup = self.manifest_path + ".bak"
            if os.path.exists(backup):
                with open(backup, "r", encoding="utf-8") as fh:
                    data = json.load(fh)
                print(f"[store] manifest.json 损坏({exc})，已回退 manifest.json.bak", flush=True)
            else:
                raise
        if not isinstance(data, dict) or not isinstance(data.get("probes"), dict):
            raise RuntimeError("manifest.json 结构非法")
        self.manifest = data
        self.manifest.setdefault("schema", SCHEMA_VERSION)
        self.manifest.setdefault("instance_id", self.instance_id)

    def _save_manifest_locked(self) -> None:
        self.manifest["updated_at"] = now_iso()
        # 保留一份上一版 manifest 备份（极小元数据，仅用于极端兜底）
        if os.path.exists(self.manifest_path):
            try:
                with open(self.manifest_path, "rb") as src, open(self.manifest_path + ".bak.tmp", "wb") as dst:
                    dst.write(src.read())
                    dst.flush()
                    os.fsync(dst.fileno())
                os.replace(self.manifest_path + ".bak.tmp", self.manifest_path + ".bak")
            except OSError:
                pass
        atomic_write_json(self.manifest_path, self.manifest)

    def recover(self) -> dict:
        """重启恢复：丢弃半写表、续做回收、清理孤儿、校验最新版。"""
        report = {"staging_files_removed": 0, "orphan_bodies_removed": 0,
                  "reclaim_targets_finished": 0, "jobs_recovered": 0,
                  "latest_pending": [], "latest_ok": []}
        with self.lock:
            # 1) 删除所有 staging 半写文件（尚未提交的上传一律舍弃）
            if os.path.isdir(self.probes_dir):
                for root, _dirs, files in os.walk(self.probes_dir):
                    if os.path.basename(root) == "staging":
                        for name in files:
                            try:
                                os.unlink(os.path.join(root, name))
                                report["staging_files_removed"] += 1
                            except FileNotFoundError:
                                pass
            # manifest 原子写的残留临时文件
            for tmp in (self.manifest_path + ".tmp", self.manifest_path + ".bak.tmp"):
                try:
                    os.unlink(tmp)
                except FileNotFoundError:
                    pass

            # 2) 载入权威 manifest
            self._load_manifest_locked()

            # 3) 续做 manifest 中停在 reclaiming 的版本（强停发生在回收中途）。
            #    释放量在进入回收流程时已记入 entry["reclaim_freed_bytes"]（删除前
            #    文件长度；开始处理时正文已缺失则为 0），此处只做幂等收尾；归属到
            #    具体作业由第 4 步按 entry["reclaim_job"] 判定。
            for probe_id, probe in list(self.manifest["probes"].items()):
                for version, entry in list(probe.get("versions", {}).items()):
                    if entry.get("lifecycle") == LIFECYCLE_RECLAIMING:
                        try:
                            self._finish_reclaim_locked(probe_id, int(version), entry)
                            report["reclaim_targets_finished"] += 1
                        except OSError as exc:
                            # unlink 失败不拖垮恢复：保留 reclaiming，下次重启再试
                            print(f"[recover] 收尾 {probe_id}@v{version} 回收失败，"
                                  f"保留 reclaiming 待下次重启: {exc}", flush=True)

            # 4) 依据回收作业日志续做：补记逐版结果与 freed_bytes，再把作业标记 recovered。
            #    释放量归属规则：只归实际删除该版的作业（manifest 中 reclaim_job 指向它）；
            #    其它选中同一版的作业记 0，避免两个作业重复计入同一批字节。
            if os.path.isdir(self.jobs_dir):
                for name in sorted(os.listdir(self.jobs_dir)):
                    if not (name.startswith("rc-") and name.endswith(".json")):
                        continue
                    jpath = os.path.join(self.jobs_dir, name)
                    try:
                        with open(jpath, "r", encoding="utf-8") as fh:
                            job = json.load(fh)
                    except Exception as exc:
                        print(f"[recover] 跳过无法读取的作业日志 {name}: {exc}", flush=True)
                        continue
                    if job.get("status") not in ("running", "pending"):
                        continue
                    job_id = job.get("id") or name[:-len(".json")]
                    job.setdefault("reclaimed", [])
                    job["freed_bytes"] = int(job.get("freed_bytes", 0) or 0)
                    all_done = True
                    for target in job.get("targets", []):
                        if target.get("state") == "done":
                            continue  # 崩溃前已落盘的结果不重算，保证不重复计入
                        probe_id = target["probe_id"]
                        version = int(target["version"])
                        probe = self.manifest["probes"].get(probe_id)
                        entry = (probe or {}).get("versions", {}).get(str(version))
                        credit = 0
                        result_status = "reclaimed"
                        if entry is None:
                            result_status = "version_missing"
                        elif entry.get("lifecycle") == LIFECYCLE_RECLAIMED:
                            # 正文已被删除：释放量只归实际删除它的那个作业
                            if entry.get("reclaim_job") == job_id:
                                credit = int(entry.get("reclaim_freed_bytes", 0) or 0)
                            else:
                                result_status = "already_reclaimed"
                        else:
                            if entry.get("lifecycle") != LIFECYCLE_RECLAIMING:
                                # 最新版始终受保护（正常选目标时已排除，这里兜底）
                                latest = int((probe or {}).get("latest_version", 0) or 0)
                                if version == latest:
                                    target["state"] = "skipped"
                                    target["error"] = "latest_version_protected"
                                    target["recovered"] = True
                                    job["updated_at"] = now_iso()
                                    atomic_write_json(jpath, job)
                                    continue
                                # 崩溃发生在本作业处理该版之前：现在以本作业名义
                                # 发起回收，先持久化删除前文件长度再 unlink
                                self._begin_reclaim_locked(probe_id, version, entry, job_id)
                                self._save_manifest_locked()
                            try:
                                freed = self._finish_reclaim_locked(probe_id, version, entry)
                            except OSError as exc:
                                all_done = False
                                print(f"[recover] 作业 {job_id} 目标 {probe_id}@v{version} "
                                      f"收尾失败，下次重启再试: {exc}", flush=True)
                                continue
                            self._save_manifest_locked()
                            # reclaiming 条目可能是别的作业发起的：只归发起者
                            if entry.get("reclaim_job") == job_id:
                                credit = freed
                            else:
                                result_status = "already_reclaimed"
                        target["state"] = "done"
                        target["recovered"] = True
                        target["result"] = {"probe_id": probe_id, "version": version,
                                            "status": result_status, "freed_bytes": credit}
                        job["reclaimed"].append({"version": version,
                                                 "size": target.get("size", 0),
                                                 "freed_bytes": credit})
                        job["freed_bytes"] += credit
                        report["reclaim_targets_finished"] += 1
                        job["updated_at"] = now_iso()
                        atomic_write_json(jpath, job)
                    if all_done:
                        job["status"] = "recovered"
                        job["recovered_at"] = now_iso()
                        report["jobs_recovered"] += 1
                    job["updated_at"] = now_iso()
                    atomic_write_json(jpath, job)
                    print(f"[recover] 回收作业 {job_id} 已续做完成"
                          f"（freed_bytes={job['freed_bytes']}）", flush=True)

            # 5) 清理孤儿正文：磁盘上存在但 manifest 无任何条目引用的 body
            referenced = set()
            for probe in self.manifest["probes"].values():
                for entry in probe.get("versions", {}).values():
                    if entry.get("file"):
                        referenced.add(os.path.normpath(entry["file"]))
            if os.path.isdir(self.probes_dir):
                for dirpath, _dirs, files in os.walk(self.probes_dir):
                    if os.path.basename(dirpath) != "bodies":
                        continue
                    for name in files:
                        ap = os.path.join(dirpath, name)
                        rel = os.path.relpath(ap, self.data_dir)
                        if os.path.normpath(rel) not in referenced:
                            try:
                                os.unlink(ap)
                                report["orphan_bodies_removed"] += 1
                                print(f"[recover] 删除未提交孤儿正文 {rel}", flush=True)
                            except FileNotFoundError:
                                pass
                fsync_dir(self.probes_dir)

            # 6) 重新校验每个探头的最新版，重建待复检状态
            dirty = False
            for probe_id, probe in self.manifest["probes"].items():
                latest = int(probe.get("latest_version", 0) or 0)
                entry = probe.get("versions", {}).get(str(latest))
                if entry is None:
                    continue
                before = (entry.get("integrity"), entry.get("review_status"))
                self._verify_entry_locked(probe_id, latest, entry)
                after = (entry.get("integrity"), entry.get("review_status"))
                if before != after:
                    dirty = True
                if entry.get("review_status") == REVIEW_PENDING:
                    report["latest_pending"].append(probe_id)
                else:
                    report["latest_ok"].append(probe_id)

            self._save_manifest_locked()
            self.recovery_report = report
            print(f"[recover] 恢复完成: {json.dumps(report, ensure_ascii=False)}", flush=True)
            return report

    # ---- 上传提交 ---------------------------------------------------------- #

    def create_staging_path(self, probe_id: str) -> str:
        d = self.staging_dir(probe_id)
        os.makedirs(d, exist_ok=True)
        return os.path.join(d, f"upload-{uuid.uuid4().hex}.part")

    def commit_upload(self, probe_id: str, staged_path: str, sha256_hex: str,
                      size: int, content_type: str | None, note: str | None) -> dict:
        with self.lock:
            probe = self.manifest["probes"].get(probe_id)
            if probe is None:
                probe = {
                    "probe_id": probe_id,
                    "dir": safe_probe_dirname(probe_id),
                    "created_at": now_iso(),
                    "updated_at": now_iso(),
                    "latest_version": 0,
                    "versions": {},
                }
                self.manifest["probes"][probe_id] = probe

            next_version = int(probe.get("latest_version", 0) or 0) + 1
            while str(next_version) in probe["versions"]:
                next_version += 1

            rel_file = self.body_rel_path(probe_id, next_version)
            final_abs = self.body_abs_path(rel_file)
            os.makedirs(os.path.dirname(final_abs), exist_ok=True)
            # 同文件系统内原子改名：半写文件永远不会出现在 bodies/
            os.replace(staged_path, final_abs)
            fsync_dir(os.path.dirname(final_abs))

            ts = now_iso()
            entry = {
                "version": next_version,
                "file": rel_file,
                "sha256": sha256_hex,
                "size": size,
                "content_type": content_type or "application/octet-stream",
                "note": note,
                "upload_id": uuid.uuid4().hex,
                "created_at": ts,
                "committed_at": ts,
                "lifecycle": LIFECYCLE_COMMITTED,
                "body_present": True,
                "integrity": "ok",
                "review_status": REVIEW_READY,
                "verified_at": ts,
            }
            probe["versions"][str(next_version)] = entry
            probe["latest_version"] = next_version
            probe["updated_at"] = ts
            self._save_manifest_locked()
            return json.loads(json.dumps(entry, ensure_ascii=False))

    # ---- 校验 -------------------------------------------------------------- #

    def _verify_entry_locked(self, probe_id: str, version: int, entry: dict) -> dict:
        """按 manifest 记录的 sha256/size 校验正文，原地更新状态。"""
        if entry.get("lifecycle") == LIFECYCLE_RECLAIMED:
            entry["integrity"] = "reclaimed"
            entry["review_status"] = "reclaimed"
            entry["verified_at"] = now_iso()
            return entry
        abs_path = self.body_abs_path(entry["file"])
        actual_sha = None
        if not os.path.exists(abs_path):
            integrity = "missing"
        else:
            try:
                actual_sha, actual_size = sha256_file(abs_path)
                if actual_sha == entry.get("sha256") and actual_size == entry.get("size"):
                    integrity = "ok"
                else:
                    integrity = "corrupt"
            except OSError:
                integrity = "missing"
        if integrity == "ok":
            review = REVIEW_READY
        else:
            review = REVIEW_PENDING  # 损坏或缺失 -> 待复检
        entry["integrity"] = integrity
        entry["review_status"] = review
        entry["actual_sha256"] = actual_sha
        entry["verified_at"] = now_iso()
        return entry

    def verify_version(self, probe_id: str, version: int) -> dict:
        with self.lock:
            entry = self._get_entry_locked(probe_id, version)
            self._verify_entry_locked(probe_id, version, entry)
            self._save_manifest_locked()
            return json.loads(json.dumps(entry, ensure_ascii=False))

    # ---- 读取快照 ---------------------------------------------------------- #

    def _get_probe_locked(self, probe_id: str) -> dict:
        probe = self.manifest["probes"].get(probe_id)
        if probe is None:
            raise HttpError(404, "probe_not_found", f"未找到探头 {probe_id} 的校准档案")
        return probe

    def _get_entry_locked(self, probe_id: str, version: int) -> dict:
        probe = self._get_probe_locked(probe_id)
        entry = probe.get("versions", {}).get(str(version))
        if entry is None:
            raise HttpError(404, "version_not_found",
                            f"探头 {probe_id} 不存在 v{version} 版本")
        return entry

    def probe_snapshot(self, probe_id: str, verify_latest: bool = True) -> dict:
        with self.lock:
            probe = self._get_probe_locked(probe_id)
            latest_version = int(probe.get("latest_version", 0) or 0)
            latest_entry = probe.get("versions", {}).get(str(latest_version)) if latest_version else None
            if verify_latest and latest_entry is not None and latest_entry.get("lifecycle") != LIFECYCLE_RECLAIMED:
                self._verify_entry_locked(probe_id, latest_version, latest_entry)
                self._save_manifest_locked()
            versions = []
            for ver in sorted(probe.get("versions", {}), key=lambda x: int(x)):
                e = probe["versions"][ver]
                versions.append({k: e.get(k) for k in (
                    "version", "sha256", "size", "content_type", "note",
                    "created_at", "committed_at", "lifecycle", "body_present",
                    "integrity", "review_status", "verified_at", "reclaimed_at",
                    "reclaim_freed_bytes", "reclaim_job")})
            distribution = self._distribution_locked(latest_entry)
            stored_bytes = sum(int(e.get("size", 0)) for e in probe["versions"].values()
                               if e.get("lifecycle") == LIFECYCLE_COMMITTED)
            reclaimed_bytes = sum(int(e.get("size", 0)) for e in probe["versions"].values()
                                  if e.get("lifecycle") == LIFECYCLE_RECLAIMED)
            latest_view = json.loads(json.dumps(latest_entry, ensure_ascii=False)) if latest_entry else None
            return {
                "ok": True,
                "probe_id": probe_id,
                "dir": probe.get("dir"),
                "created_at": probe.get("created_at"),
                "updated_at": probe.get("updated_at"),
                "latest_version": latest_version or None,
                "distribution_status": distribution,
                "latest": latest_view,
                "version_count": len(versions),
                "stored_bytes": stored_bytes,
                "reclaimed_bytes": reclaimed_bytes,
                "versions": versions,
                "time": now_iso(),
            }

    @staticmethod
    def _distribution_locked(latest_entry: dict | None) -> str:
        if latest_entry is None:
            return "empty"
        if latest_entry.get("lifecycle") == LIFECYCLE_RECLAIMED:
            return "unknown"
        if latest_entry.get("integrity") == "ok":
            return REVIEW_READY
        return REVIEW_PENDING

    def list_probes(self) -> dict:
        with self.lock:
            probes = []
            for probe_id in sorted(self.manifest["probes"]):
                probe = self.manifest["probes"][probe_id]
                latest_version = int(probe.get("latest_version", 0) or 0)
                latest_entry = probe.get("versions", {}).get(str(latest_version)) if latest_version else None
                if latest_entry is not None and latest_entry.get("lifecycle") != LIFECYCLE_RECLAIMED:
                    self._verify_entry_locked(probe_id, latest_version, latest_entry)
                distribution = self._distribution_locked(latest_entry)
                probes.append({
                    "probe_id": probe_id,
                    "latest_version": latest_version or None,
                    "distribution_status": distribution,
                    "latest_integrity": latest_entry.get("integrity") if latest_entry else None,
                    "version_count": len(probe.get("versions", {})),
                    "stored_bytes": sum(int(e.get("size", 0)) for e in probe["versions"].values()
                                       if e.get("lifecycle") == LIFECYCLE_COMMITTED),
                    "updated_at": probe.get("updated_at"),
                })
            self._save_manifest_locked()
            return {"ok": True, "service": SERVICE_NAME, "instance_id": self.instance_id,
                    "count": len(probes), "probes": probes, "time": now_iso()}

    # ---- 回收 --------------------------------------------------------------- #

    def select_targets(self, probe_id: str, spec: dict) -> list[int]:
        """按回收策略选出目标版本号（升序），始终排除当前最新版。"""
        with self.lock:
            probe = self._get_probe_locked(probe_id)
            latest = int(probe.get("latest_version", 0) or 0)
            all_versions = sorted(int(v) for v in probe.get("versions", {}))
            active = [v for v in all_versions
                      if probe["versions"][str(v)].get("lifecycle") != LIFECYCLE_RECLAIMED]

            if spec.get("versions"):
                wanted = []
                for raw in spec["versions"]:
                    v = parse_version_token(raw)
                    if v is not None:
                        wanted.append(v)
                targets = [v for v in dict.fromkeys(wanted)
                           if str(v) in probe["versions"] and v != latest]
                return sorted(targets)

            if spec.get("before_version") is not None:
                boundary = parse_version_token(spec["before_version"])
                if boundary is None:
                    raise HttpError(400, "invalid_policy", "before_version 必须是版本号")
                return sorted(v for v in active if v < boundary and v != latest)

            keep_raw = spec.get("keep", 1)
            try:
                keep = int(keep_raw)
            except (TypeError, ValueError):
                raise HttpError(400, "invalid_policy", "keep 必须是整数（保留最新 N 版）")
            if keep < 0:
                raise HttpError(400, "invalid_policy", "keep 不能为负数")
            keep_set = set(active[-keep:]) if keep > 0 else set()
            return sorted(v for v in active if v not in keep_set and v != latest)

    def create_job(self, probe_id: str, targets: list[int], policy: dict,
                   mode: str, step_delay_ms: int) -> dict:
        with self.lock:
            probe = self._get_probe_locked(probe_id)
            job_id = "rc-" + uuid.uuid4().hex[:16]
            job = {
                "id": job_id,
                "kind": "reclaim",
                "status": "running",
                "mode": mode,  # sync / async / recovery
                "created_at": now_iso(),
                "updated_at": now_iso(),
                "probe_id": probe_id,
                "policy": policy,
                "step_delay_ms": step_delay_ms,
                "targets": [],
                "reclaimed": [],
                "freed_bytes": 0,
                "error": None,
            }
            for v in targets:
                entry = probe["versions"][str(v)]
                job["targets"].append({
                    "probe_id": probe_id,
                    "version": v,
                    "file": entry.get("file"),
                    "size": int(entry.get("size", 0)),
                    "sha256": entry.get("sha256"),
                    "state": "pending",
                })
            atomic_write_json(self.job_path(job_id), job)
            return job

    def load_job(self, job_id: str) -> dict:
        if not re.fullmatch(r"rc-[A-Za-z0-9]{16}", job_id or ""):
            raise HttpError(400, "invalid_job_id", "作业号格式非法")
        path = self.job_path(job_id)
        if not os.path.exists(path):
            raise HttpError(404, "job_not_found", f"未找到回收作业 {job_id}")
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)

    def list_jobs(self) -> list[dict]:
        if not os.path.isdir(self.jobs_dir):
            return []
        out = []
        for name in sorted(os.listdir(self.jobs_dir), reverse=True):
            if not (name.startswith("rc-") and name.endswith(".json")):
                continue
            try:
                with open(os.path.join(self.jobs_dir, name), "r", encoding="utf-8") as fh:
                    job = json.load(fh)
                out.append({k: job.get(k) for k in ("id", "status", "mode", "probe_id",
                                                    "created_at", "updated_at", "freed_bytes")})
                out[-1]["target_count"] = len(job.get("targets", []))
            except Exception:
                continue
        return out

    def _begin_reclaim_locked(self, probe_id: str, version: int, entry: dict,
                              job_id: str | None) -> None:
        """回收阶段一：记录回收意图、归属作业与「删除前文件长度」。

        释放量按删除前的文件长度计算；开始处理该版时正文已缺失的记 0。
        本方法只改内存——调用方必须在 unlink 正文之前落盘 manifest，
        这样即使删正文后立刻强停，重启仍能知道这版由谁删、删前多大。"""
        rel = entry.get("file")
        pre_size = 0
        if rel:
            try:
                pre_size = os.stat(self.body_abs_path(rel)).st_size
            except FileNotFoundError:
                pre_size = 0
        entry["reclaim_freed_bytes"] = int(pre_size)
        entry["reclaim_job"] = job_id
        entry["reclaim_started_at"] = now_iso()
        entry["lifecycle"] = LIFECYCLE_RECLAIMING

    def _finish_reclaim_locked(self, probe_id: str, version: int, entry: dict) -> int:
        """回收阶段二+三（幂等）：unlink 正文（如还在）并置 reclaimed 墓碑。返回释放字节。

        释放量以阶段一记录的 reclaim_freed_bytes（删除前文件长度）为准；
        兼容无记录的旧状态：文件仍在则按当前长度计，已缺失记 0。"""
        rel = entry.get("file")
        abs_path = self.body_abs_path(rel) if rel else None
        recorded = entry.get("reclaim_freed_bytes")
        if recorded is None:
            recorded = 0
            if abs_path:
                try:
                    recorded = os.stat(abs_path).st_size
                except FileNotFoundError:
                    recorded = 0
        freed = int(recorded)
        if abs_path:
            try:
                os.unlink(abs_path)
                fsync_dir(os.path.dirname(abs_path))
            except FileNotFoundError:
                pass
            # 其它 OSError 向上抛：条目保持 reclaiming，下次重启/调用幂等重试
        entry["lifecycle"] = LIFECYCLE_RECLAIMED
        entry["body_present"] = False
        entry["reclaimed_at"] = now_iso()
        entry["integrity"] = "reclaimed"
        entry["reclaim_freed_bytes"] = freed
        if entry.get("review_status") == REVIEW_PENDING:
            entry["review_status"] = REVIEW_PENDING  # 历史待复检标记保留
        else:
            entry["review_status"] = "reclaimed"
        return freed

    def reclaim_one(self, probe_id: str, version: int, job_id: str | None = None) -> dict:
        """回收单个版本（API 直接调用 / 作业 worker 调用），全程持锁、状态机落盘。"""
        with self.lock:
            probe = self._get_probe_locked(probe_id)
            latest = int(probe.get("latest_version", 0) or 0)
            if version == latest:
                raise LatestProtected(probe_id, version)
            entry = probe.get("versions", {}).get(str(version))
            if entry is None:
                raise HttpError(404, "version_not_found",
                                f"探头 {probe_id} 不存在 v{version} 版本")
            if entry.get("lifecycle") == LIFECYCLE_RECLAIMED:
                # 已被其它作业/请求删除：本次调用没有释放任何字节
                return {"probe_id": probe_id, "version": version, "status": "already_reclaimed",
                        "freed_bytes": 0}
            # 阶段一：持久化回收意图 + 删除前文件长度 + 归属作业（强停后重启按此续算）
            self._begin_reclaim_locked(probe_id, version, entry, job_id)
            self._save_manifest_locked()
            # 阶段二：删除正文 + 阶段三：标记已回收（同一临界区内完成 unlink）
            freed = self._finish_reclaim_locked(probe_id, version, entry)
            self._save_manifest_locked()
            return {"probe_id": probe_id, "version": version, "status": "reclaimed",
                    "freed_bytes": freed}

    def run_job(self, job_id: str, step_delay_ms: int | None = None) -> dict:
        """按作业日志逐个回收；每个目标独立落盘，可被强停后恢复。"""
        job = self.load_job(job_id)
        delay = job.get("step_delay_ms", 0) if step_delay_ms is None else step_delay_ms
        for target in job.get("targets", []):
            if target.get("state") == "done":
                continue
            probe_id = target["probe_id"]
            version = int(target["version"])
            try:
                info = self.reclaim_one(probe_id, version, job_id=job_id)
                target["state"] = "done"
                target["result"] = info
                job["reclaimed"].append({"version": version,
                                         "size": target.get("size", 0),
                                         "freed_bytes": info.get("freed_bytes", 0)})
                job["freed_bytes"] = int(job.get("freed_bytes", 0)) + int(info.get("freed_bytes", 0))
            except LatestProtected as exc:
                target["state"] = "skipped"
                target["error"] = exc.code
            except HttpError as exc:
                target["state"] = "failed"
                target["error"] = exc.code
            except Exception as exc:  # 单个目标失败不影响其它目标与新表提交
                target["state"] = "failed"
                target["error"] = str(exc)
                print(f"[reclaim] 作业 {job_id} 目标 {probe_id}@v{version} 失败: {exc}", flush=True)
            job["updated_at"] = now_iso()
            atomic_write_json(self.job_path(job_id), job)
            if delay:
                time.sleep(max(0, min(int(delay), 5000)) / 1000.0)
        job["status"] = "completed"
        job["completed_at"] = now_iso()
        job["updated_at"] = now_iso()
        atomic_write_json(self.job_path(job_id), job)
        return job


# --------------------------------------------------------------------------- #
# HTTP 层
# --------------------------------------------------------------------------- #

STORE: Store | None = None
MAX_UPLOAD_BYTES = int(os.environ.get("MAX_UPLOAD_BYTES", str(DEFAULT_MAX_UPLOAD_BYTES)))


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = 300
    server_version = f"{SERVICE_NAME}/{SERVICE_VERSION}"

    # 静默默认访问日志，改为带状态的简洁日志
    def log_message(self, fmt, *args):
        sys.stderr.write(f"[http] {self.log_date_time_string()} {self.address_string()} {fmt % args}\n")
        sys.stderr.flush()

    # ---- 响应辅助 ---------------------------------------------------------- #

    def _send_headers(self, status: int, headers: dict | None = None,
                      content_length: int | None = None, content_type: str | None = None):
        # send_response 已附带 Server 与 Date 头
        self.send_response(status)
        if content_type:
            self.send_header("Content-Type", content_type)
        if content_length is not None:
            self.send_header("Content-Length", str(content_length))
        if headers:
            for k, v in headers.items():
                self.send_header(k, _header_safe(v))
        self.end_headers()

    def send_json(self, status: int, obj: dict | list, headers: dict | None = None):
        payload = json.dumps(obj, ensure_ascii=False, indent=2).encode("utf-8")
        hdrs = {"Content-Type": "application/json; charset=utf-8"}
        if headers:
            hdrs.update(headers)
        if status >= 400:
            # 错误响应后不复用连接，避免未读请求体导致的流水线错位
            self.close_connection = True
            hdrs["Connection"] = "close"
        self._send_headers(status, hdrs, content_length=len(payload))
        if self.command != "HEAD":
            try:
                self.wfile.write(payload)
            except (BrokenPipeError, ConnectionResetError):
                self.close_connection = True

    def send_bytes(self, status: int, data: bytes, content_type: str = "application/octet-stream",
                   headers: dict | None = None):
        hdrs = {"Content-Type": content_type}
        if headers:
            hdrs.update(headers)
        self._send_headers(status, hdrs, content_length=len(data))
        if self.command != "HEAD":
            try:
                self.wfile.write(data)
            except (BrokenPipeError, ConnectionResetError):
                self.close_connection = True

    def send_file(self, abs_path: str, content_type: str, extra_headers: dict | None = None,
                  known_size: int | None = None):
        # 先打开文件再发响应头：若在与回收的极小竞态中正文已被删除，可在发头前报错
        try:
            fh = open(abs_path, "rb")
        except OSError:
            raise HttpError(409, "body_missing", "校准表正文文件缺失，该版本待复检或已回收")
        try:
            size = known_size if known_size is not None else os.fstat(fh.fileno()).st_size
            hdrs = dict(extra_headers or {})
            self._send_headers(200, hdrs, content_length=size, content_type=content_type)
            if self.command == "HEAD":
                return
            try:
                while True:
                    block = fh.read(CHUNK)
                    if not block:
                        break
                    self.wfile.write(block)
            except (BrokenPipeError, ConnectionResetError):
                self.close_connection = True
        finally:
            fh.close()

    # ---- 请求体读取 -------------------------------------------------------- #

    def _content_length(self) -> int | None:
        raw = self.headers.get("Content-Length")
        if raw is None:
            return None
        try:
            return int(raw)
        except ValueError:
            raise HttpError(400, "bad_request", "非法 Content-Length")

    def read_body_bytes(self) -> bytes:
        length = self._content_length()
        if length is not None:
            if length > MAX_UPLOAD_BYTES:
                raise HttpError(413, "payload_too_large",
                                f"上传体超过上限 {MAX_UPLOAD_BYTES} 字节")
            data = self.rfile.read(length)
            if len(data) != length:
                raise HttpError(400, "truncated_body", "请求体读取不完整")
            return data
        if (self.headers.get("Transfer-Encoding") or "").lower() == "chunked":
            return self._read_chunked()
        # 无长度且非 chunked：读到 EOF（仅用于短请求）
        data = self.rfile.read(MAX_UPLOAD_BYTES + 1)
        if len(data) > MAX_UPLOAD_BYTES:
            raise HttpError(413, "payload_too_large", "上传体超过上限")
        return data

    def _read_chunked(self) -> bytes:
        out = bytearray()
        while True:
            line = self.rfile.readline(65536)
            if not line:
                break
            size_part = line.split(b";", 1)[0].strip()
            try:
                chunk_size = int(size_part, 16)
            except ValueError:
                raise HttpError(400, "bad_chunked", "非法 chunked 编码")
            if chunk_size == 0:
                self.rfile.readline()  # 尾部 CRLF
                break
            if len(out) + chunk_size > MAX_UPLOAD_BYTES:
                raise HttpError(413, "payload_too_large", "上传体超过上限")
            remaining = chunk_size
            while remaining > 0:
                block = self.rfile.read(min(CHUNK, remaining))
                if not block:
                    raise HttpError(400, "truncated_body", "chunked 体不完整")
                out.extend(block)
                remaining -= len(block)
            self.rfile.readline()  # chunk 后 CRLF
        return bytes(out)

    def stream_raw_to_staging(self, probe_id: str) -> tuple[str, str, int]:
        """把原始请求体流式写入 staging .part，边写边算 sha256。"""
        assert STORE is not None
        staging = STORE.create_staging_path(probe_id)
        h = hashlib.sha256()
        size = 0
        length = self._content_length()
        too_large = False
        try:
            with open(staging, "wb") as dst:
                if length is not None:
                    if length > MAX_UPLOAD_BYTES:
                        raise HttpError(413, "payload_too_large", f"上传体超过上限 {MAX_UPLOAD_BYTES} 字节")
                    remaining = length
                    while remaining > 0:
                        block = self.rfile.read(min(CHUNK, remaining))
                        if not block:
                            raise HttpError(400, "truncated_body", "上传体读取不完整")
                        dst.write(block)
                        h.update(block)
                        size += len(block)
                        remaining -= len(block)
                    dst.flush()
                    os.fsync(dst.fileno())
                elif (self.headers.get("Transfer-Encoding") or "").lower() == "chunked":
                    # 复用 chunked 解码但落盘
                    while True:
                        line = self.rfile.readline(65536)
                        if not line:
                            break
                        size_part = line.split(b";", 1)[0].strip()
                        chunk_size = int(size_part, 16)
                        if chunk_size == 0:
                            self.rfile.readline()
                            break
                        remaining = chunk_size
                        while remaining > 0:
                            block = self.rfile.read(min(CHUNK, remaining))
                            if not block:
                                raise HttpError(400, "truncated_body", "chunked 体不完整")
                            if size + len(block) > MAX_UPLOAD_BYTES:
                                too_large = True
                                raise HttpError(413, "payload_too_large", "上传体超过上限")
                            dst.write(block)
                            h.update(block)
                            size += len(block)
                            remaining -= len(block)
                        self.rfile.readline()
                    dst.flush()
                    os.fsync(dst.fileno())
                else:
                    while True:
                        block = self.rfile.read(CHUNK)
                        if not block:
                            break
                        if size + len(block) > MAX_UPLOAD_BYTES:
                            too_large = True
                            raise HttpError(413, "payload_too_large", "上传体超过上限")
                        dst.write(block)
                        h.update(block)
                        size += len(block)
                    dst.flush()
                    os.fsync(dst.fileno())
        except BaseException:
            try:
                os.unlink(staging)
            except OSError:
                pass
            raise
        if too_large:
            try:
                os.unlink(staging)
            except OSError:
                pass
            raise HttpError(413, "payload_too_large", "上传体超过上限")
        return staging, h.hexdigest(), size

    def stage_bytes(self, probe_id: str, data: bytes) -> tuple[str, str, int]:
        assert STORE is not None
        if len(data) > MAX_UPLOAD_BYTES:
            raise HttpError(413, "payload_too_large", "上传体超过上限")
        staging = STORE.create_staging_path(probe_id)
        h = hashlib.sha256(data).hexdigest()
        with open(staging, "wb") as dst:
            dst.write(data)
            dst.flush()
            os.fsync(dst.fileno())
        return staging, h, len(data)

    # ---- 路由分发 ---------------------------------------------------------- #

    def do_GET(self):
        self.dispatch("GET")

    def do_HEAD(self):
        self.dispatch("HEAD")

    def do_POST(self):
        self.dispatch("POST")

    def do_PUT(self):
        self.dispatch("PUT")

    def do_DELETE(self):
        self.dispatch("DELETE")

    def dispatch(self, method: str):
        assert STORE is not None
        try:
            parsed = urlsplit(self.path)
            path = self._decode_path(parsed.path)
            query = {k: v[0] for k, v in parse_qs(parsed.query, keep_blank_values=True).items()}
            self.query = query
            path = self._canonical_prefix(path)

            route = self._match(method, path)
            if route is None:
                self.send_json(404, {"ok": False, "error": "not_found",
                                     "code": "route_not_found",
                                     "message": f"没有 {method} {self.path} 对应的接口；见 GET /docs"})
                return
            handler, kwargs = route
            handler(**kwargs)
        except HttpError as exc:
            self.send_json(exc.status, {"ok": False, "error": exc.code, "code": exc.code,
                                        "message": exc.message, **exc.extra})
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
        except Exception as exc:  # 单请求异常不得拖垮服务
            traceback.print_exc()
            try:
                self.send_json(500, {"ok": False, "error": "internal_error",
                                     "code": "internal_error", "message": str(exc)})
            except Exception:
                self.close_connection = True

    @staticmethod
    def _decode_path(p: str) -> str:
        # 兼容请求行里直接携带的原始 UTF-8 中文探头号
        try:
            p = p.encode("latin-1").decode("utf-8")
        except (UnicodeEncodeError, UnicodeDecodeError):
            pass
        return unquote(p, encoding="utf-8", errors="replace")

    @staticmethod
    def _canonical_prefix(path: str) -> str:
        for prefix in ("/api/v1", "/api", "/v1"):
            if path == prefix:
                return "/"
            if path.startswith(prefix + "/"):
                return path[len(prefix):]
        return path

    def _match(self, method: str, path: str):
        # 顺序即优先级：更具体的路由在前
        table = [
            ("GET", "/", self.h_catalog),
            ("GET", "/docs", self.h_docs),
            ("GET", "/openapi.json", self.h_openapi),
            ("GET", "/healthz", self.h_health),
            ("GET", "/health", self.h_health),
            ("GET", "/ping", self.h_health),
            ("GET", "/probes", self.h_list_probes),
            ("GET", "/probes/{probe}/status", self.h_probe_status),
            ("GET", "/probes/{probe}/state", self.h_probe_status),
            ("GET", "/probes/{probe}/calibration-status", self.h_probe_status),
            ("GET", "/probes/{probe}/calibrations", self.h_list_versions),
            ("GET", "/probes/{probe}/calibrations/latest/download", self.h_latest),
            ("HEAD", "/probes/{probe}/calibrations/latest/download", self.h_latest),
            ("GET", "/probes/{probe}/calibrations/latest", self.h_latest),
            ("HEAD", "/probes/{probe}/calibrations/latest", self.h_latest),
            ("GET", "/probes/{probe}/calibration/latest", self.h_latest),
            ("GET", "/probes/{probe}/latest", self.h_latest),
            ("GET", "/download/{probe}", self.h_latest),
            ("GET", "/probes/{probe}/calibrations/{version}", self.h_get_version),
            ("HEAD", "/probes/{probe}/calibrations/{version}", self.h_get_version),
            ("GET", "/probes/{probe}", self.h_get_probe),
            ("POST", "/probes/{probe}/calibrations", self.h_upload),
            ("PUT", "/probes/{probe}/calibrations", self.h_upload),
            ("POST", "/probes/{probe}/calibration", self.h_upload),
            ("PUT", "/probes/{probe}/calibration", self.h_upload),
            ("POST", "/probes/{probe}/upload", self.h_upload),
            ("POST", "/probes/{probe}/calibrations/latest", self.h_upload),
            ("PUT", "/probes/{probe}/calibrations/latest", self.h_upload),
            ("POST", "/probes/{probe}/reclaim", self.h_reclaim),
            ("POST", "/probes/{probe}/reclaim-old", self.h_reclaim),
            ("POST", "/probes/{probe}/versions/reclaim", self.h_reclaim),
            ("DELETE", "/probes/{probe}/calibrations/{version}", self.h_delete_version),
            ("DELETE", "/probes/{probe}/calibrations", self.h_reclaim_delete_collection),
            ("GET", "/jobs/{job}", self.h_get_job),
            ("GET", "/reclaims/{job}", self.h_get_job),
            ("GET", "/reclaims", self.h_list_jobs),
            ("POST", "/reclaim", self.h_reclaim_query),
            ("POST", "/calibrations", self.h_upload_query),
            ("PUT", "/calibrations", self.h_upload_query),
            ("GET", "/calibrations/latest", self.h_latest_query),
            ("GET", "/calibrations", self.h_calibrations_query),
            ("GET", "/calibration/latest", self.h_latest_query),
            # ---- 额外常见路径别名（参数形态，置于精确路由之后） ----
            ("GET", "/calibration/{probe}/latest", self.h_latest),
            ("GET", "/calibrations/{probe}/latest", self.h_latest),
            ("HEAD", "/calibrations/{probe}/latest", self.h_latest),
            ("GET", "/calibrations/{probe}/status", self.h_probe_status),
            ("GET", "/calibrations/{probe}", self.h_get_probe),
            ("POST", "/calibrations/{probe}", self.h_upload),
            ("PUT", "/calibrations/{probe}", self.h_upload),
            ("POST", "/calibration/upload", self.h_upload_query),
            ("POST", "/calibrations/upload", self.h_upload_query),
        ]
        for m, pattern, fn in table:
            if m != method:
                continue
            rx = "^" + re.sub(r"\{(\w+)\}", r"(?P<\1>[^/]+)", pattern) + "$"
            mt = re.match(rx, path)
            if mt:
                return fn, mt.groupdict()
        return None

    # ---- 元信息 / 健康 ----------------------------------------------------- #

    def h_health(self, **_kw):
        self.send_json(200, {"status": "ok", "service": SERVICE_NAME,
                             "version": SERVICE_VERSION, "instance_id": STORE.instance_id,
                             "time": now_iso(),
                             "recovery": STORE.recovery_report})

    def h_catalog(self, **_kw):
        self.send_json(200, {
            "service": SERVICE_NAME,
            "title": "离线检定站 · 压力探头校准表归档 API（单实例）",
            "version": SERVICE_VERSION,
            "instance_id": STORE.instance_id,
            "time": now_iso(),
            "docs_html": "/docs",
            "openapi": "/openapi.json",
            "status_legend": {
                "ready": "最新已提交表正文校验通过，检测台可下载下发",
                "pending_reinspection": "最新已提交表正文损坏或缺失，该版待复检；不回退旧版下发；提交新表后恢复",
                "reclaimed": "旧版正文已回收磁盘，元数据保留为墓碑",
            },
            "endpoints": [
                {"method": "GET", "path": "/healthz", "desc": "健康检查"},
                {"method": "GET", "path": "/probes", "desc": "全部探头及最新版下发状态"},
                {"method": "GET", "path": "/probes/{probe_id}", "desc": "探头档案与全部版本"},
                {"method": "GET", "path": "/probes/{probe_id}/status", "desc": "最新版完整性/待复检状态（机器可读）"},
                {"method": "POST", "path": "/probes/{probe_id}/calibrations", "desc": "上传校准表（原始字节/JSON/base64/multipart），提交后返回版号"},
                {"method": "GET", "path": "/probes/{probe_id}/calibrations/latest", "desc": "下载最新已提交表；损坏返回 409 pending_reinspection；?meta=1 返回状态 JSON"},
                {"method": "GET", "path": "/probes/{probe_id}/calibrations/{version}", "desc": "下载指定版本（v1/1）"},
                {"method": "GET", "path": "/probes/{probe_id}/calibrations", "desc": "版本清单（含校验与回收状态）"},
                {"method": "POST", "path": "/probes/{probe_id}/reclaim", "desc": "回收旧版；body {\"keep\":1} 或 {\"versions\":[1]} 或 {\"before_version\":3}；{\"async\":true} 后台执行"},
                {"method": "DELETE", "path": "/probes/{probe_id}/calibrations/{version}", "desc": "回收单个旧版（最新版受保护）"},
                {"method": "GET", "path": "/jobs/{job_id}", "desc": "查询回收作业进度"},
                {"method": "GET", "path": "/reclaims", "desc": "回收作业列表"},
            ],
            "aliases": "所有 /api/v1 与 /api 前缀路径等价；上传也支持 POST /calibrations?probe_id=...",
        })

    def h_docs(self, **_kw):
        html = DOCS_HTML.encode("utf-8")
        self._send_headers(200, {"Content-Type": "text/html; charset=utf-8",
                                 "Content-Length": str(len(html))})
        if self.command != "HEAD":
            self.wfile.write(html)

    def h_openapi(self, **_kw):
        self.send_json(200, OPENAPI)

    # ---- 探头 / 版本查询 --------------------------------------------------- #

    def h_list_probes(self, **_kw):
        self.send_json(200, STORE.list_probes())

    def h_get_probe(self, probe: str, **_kw):
        self.send_json(200, STORE.probe_snapshot(probe))

    def h_probe_status(self, probe: str, **_kw):
        snap = STORE.probe_snapshot(probe)
        latest = snap.get("latest") or {}
        self.send_json(200, {
            "ok": True,
            "probe_id": probe,
            "latest_version": snap.get("latest_version"),
            "distribution_status": snap["distribution_status"],
            "review_status": latest.get("review_status") if latest else None,
            "integrity": latest.get("integrity") if latest else None,
            "sha256": latest.get("sha256") if latest else None,
            "actual_sha256": latest.get("actual_sha256") if latest else None,
            "size": latest.get("size") if latest else None,
            "time": snap["time"],
            "hint": ("最新校准表正文校验失败，该版待复检；请重新检定并上传新表以恢复下发"
                     if snap["distribution_status"] == REVIEW_PENDING else
                     "最新已提交表校验通过，可下载下发"),
        })

    def h_list_versions(self, probe: str, **_kw):
        snap = STORE.probe_snapshot(probe)
        self.send_json(200, {"ok": True, "probe_id": probe,
                              "latest_version": snap["latest_version"],
                              "distribution_status": snap["distribution_status"],
                              "versions": snap["versions"], "time": snap["time"]})

    def _pending_payload(self, probe: str, entry: dict, verified: dict | None = None) -> dict:
        v = verified or entry
        return {
            "ok": False,
            "error": "latest_version_pending_reinspection",
            "code": "PENDING_REINSPECTION",
            "message": (f"探头 {probe} 的最新已提交校准表 v{entry['version']} 正文校验未通过"
                        f"（{v.get('integrity')}），该版本标记为待复检；"
                        "即使上一版完好也不会自动回退下发，请重新检定后上传新表恢复。"),
            "probe_id": probe,
            "version": entry["version"],
            "status": REVIEW_PENDING,
            "review_status": REVIEW_PENDING,
            "integrity": v.get("integrity"),
            "expected_sha256": entry.get("sha256"),
            "actual_sha256": v.get("actual_sha256"),
            "time": now_iso(),
        }

    def h_latest(self, probe: str, **_kw):
        meta_only = self.query.get("meta") in ("1", "true", "yes") or \
            self.query.get("format") == "json" or \
            (self.headers.get("Accept", "").lower().startswith("application/json"))
        snap = STORE.probe_snapshot(probe)
        latest = snap.get("latest")
        if not latest:
            raise HttpError(404, "calibration_not_found", f"探头 {probe} 尚无已提交校准表")
        if meta_only:
            self.send_json(200, {"ok": True, "probe_id": probe, "latest": latest,
                                 "distribution_status": snap["distribution_status"],
                                 "time": snap["time"]})
            return
        if latest.get("integrity") != "ok":
            payload = self._pending_payload(probe, latest)
            self.send_json(409, payload, {"X-Review-Status": REVIEW_PENDING,
                                          "X-Probe-Id": probe, "X-Version": str(latest["version"])})
            return
        abs_path = STORE.body_abs_path(latest["file"])
        filename = f"{safe_probe_dirname(probe)}-v{latest['version']:06d}.cal"
        self.send_file(abs_path, latest.get("content_type") or "application/octet-stream", {
            "X-Probe-Id": probe,
            "X-Version": str(latest["version"]),
            "X-Sha256": latest["sha256"],
            "X-Size": str(latest["size"]),
            "X-Integrity": "ok",
            "X-Review-Status": REVIEW_READY,
            "X-Committed-At": latest.get("committed_at", ""),
            "Content-Disposition": f'attachment; filename="{filename}"',
            "Cache-Control": "no-store",
        }, known_size=latest.get("size"))

    def h_get_version(self, probe: str, version: str, **_kw):
        v = parse_version_token(version)
        if v is None:
            raise HttpError(400, "bad_version", f"非法版本号 {version!r}")
        entry = STORE.verify_version(probe, v)
        meta_only = self.query.get("meta") in ("1", "true", "yes") or \
            self.query.get("format") == "json" or \
            self.headers.get("Accept", "").lower().startswith("application/json")
        if entry.get("lifecycle") == LIFECYCLE_RECLAIMED:
            if meta_only:
                self.send_json(200, {"ok": True, "probe_id": probe, "version": v, "entry": entry})
            else:
                self.send_json(410, {"ok": False, "error": "version_reclaimed",
                                     "code": "VERSION_RECLAIMED",
                                     "message": f"探头 {probe} v{v} 正文已被回收",
                                     "probe_id": probe, "version": v})
            return
        if meta_only:
            self.send_json(200, {"ok": True, "probe_id": probe, "version": v, "entry": entry})
            return
        if entry.get("integrity") != "ok":
            self.send_json(409, self._pending_payload(probe, entry),
                           {"X-Review-Status": REVIEW_PENDING})
            return
        abs_path = STORE.body_abs_path(entry["file"])
        filename = f"{safe_probe_dirname(probe)}-v{v:06d}.cal"
        self.send_file(abs_path, entry.get("content_type") or "application/octet-stream", {
            "X-Probe-Id": probe, "X-Version": str(v),
            "X-Sha256": entry["sha256"], "X-Size": str(entry["size"]),
            "X-Integrity": "ok", "X-Review-Status": entry.get("review_status", REVIEW_READY),
            "Content-Disposition": f'attachment; filename="{filename}"',
            "Cache-Control": "no-store",
        }, known_size=entry.get("size"))

    def h_latest_query(self, **_kw):
        probe = self.query.get("probe_id") or self.query.get("probe")
        if not probe:
            raise HttpError(400, "missing_probe_id", "需要 query 参数 probe_id")
        self.h_latest(probe=probe)

    def h_calibrations_query(self, **_kw):
        probe = self.query.get("probe_id") or self.query.get("probe")
        if probe and self.query.get("latest") in ("1", "true", "yes"):
            self.h_latest(probe=probe)
        elif probe:
            self.h_list_versions(probe=probe)
        else:
            self.h_list_probes()

    # ---- 上传 -------------------------------------------------------------- #

    def _parse_structured_upload(self, path_probe: str | None):
        """解析 JSON / multipart 上传。返回 (probe_id, data_bytes, content_type, note, client_sha)。"""
        ctype = (self.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
        note = self.headers.get("X-Note") or self.query.get("note")
        client_sha = self.headers.get("X-Checksum-Sha256") or self.query.get("sha256")
        probe_id = path_probe or self.query.get("probe_id") or self.query.get("probe")

        if ctype == "application/json":
            raw = self.read_body_bytes()
            try:
                payload = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise HttpError(400, "bad_json", f"JSON 解析失败: {exc}")
            if not isinstance(payload, dict):
                raise HttpError(400, "bad_json", "上传 JSON 必须是对象")
            probe_id = probe_id or payload.get("probe_id") or payload.get("probe")
            note = note or payload.get("note")
            client_sha = client_sha or payload.get("sha256")
            if payload.get("content_base64") is not None:
                try:
                    data = base64.b64decode(payload["content_base64"], validate=True)
                except Exception:
                    raise HttpError(400, "bad_base64", "content_base64 不是合法 base64")
                content_type = payload.get("content_type") or "application/octet-stream"
            elif payload.get("content") is not None:
                data = str(payload["content"]).encode("utf-8")
                content_type = payload.get("content_type") or "text/plain; charset=utf-8"
            elif payload.get("data_base64") is not None:
                try:
                    data = base64.b64decode(payload["data_base64"], validate=True)
                except Exception:
                    raise HttpError(400, "bad_base64", "data_base64 不是合法 base64")
                content_type = payload.get("content_type") or "application/octet-stream"
            else:
                raise HttpError(400, "missing_content",
                                 "JSON 上传需要 content（文本）或 content_base64（二进制）字段")
            return probe_id, data, content_type, note, client_sha

        if ctype == "multipart/form-data":
            boundary = None
            for part in (self.headers.get("Content-Type") or "").split(";"):
                part = part.strip()
                if part.startswith("boundary="):
                    boundary = part[len("boundary="):].strip('"')
            if not boundary:
                raise HttpError(400, "bad_multipart", "multipart 缺少 boundary")
            raw = self.read_body_bytes()
            fields, files = parse_multipart(raw, boundary.encode("ascii"))
            if not probe_id:
                probe_id = fields.get("probe_id") or fields.get("probe")
            note = note or fields.get("note")
            client_sha = client_sha or fields.get("sha256")
            if not files:
                raise HttpError(400, "missing_file", "multipart 中没有文件字段")
            _filename, fdata, fctype = files[0]  # 取第一个文件字段
            return probe_id, fdata, fctype or "application/octet-stream", note, client_sha

        raise HttpError(415, "unsupported_media_type",
                        f"不支持的 Content-Type: {ctype or '(空)'}；原始字节请直接以 application/octet-stream 上传")

    @staticmethod
    def _coerce_note(note) -> str | None:
        if note is None:
            return None
        return str(note)

    def h_upload(self, probe: str | None = None, **_kw):
        ctype = (self.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
        if ctype in ("application/json", "multipart/form-data"):
            probe_id, data, content_type, note, client_sha = self._parse_structured_upload(probe)
            if not probe_id:
                raise HttpError(400, "missing_probe_id", "必须提供探头号（路径或 JSON 字段 probe_id）")
            staged, sha, size = self.stage_bytes(str(probe_id), data)
            if client_sha and str(client_sha).lower() != sha:
                try:
                    os.unlink(staged)
                except OSError:
                    pass
                raise HttpError(400, "checksum_mismatch",
                                f"客户端声明 sha256={client_sha} 与实际正文 {sha} 不一致")
        else:
            # 原始字节流：直接流式写入 staging 并边写边算哈希
            probe_id = probe or self.query.get("probe_id") or self.query.get("probe")
            if not probe_id:
                raise HttpError(400, "missing_probe_id", "路径或 query 中必须提供探头号")
            note = self.headers.get("X-Note") or self.query.get("note")
            client_sha = self.headers.get("X-Checksum-Sha256") or self.query.get("sha256")
            staged, sha, size = self.stream_raw_to_staging(str(probe_id))
            if client_sha and str(client_sha).lower() != sha:
                try:
                    os.unlink(staged)
                except OSError:
                    pass
                raise HttpError(400, "checksum_mismatch",
                                f"客户端声明 sha256={client_sha} 与实际正文 {sha} 不一致")
            content_type = ctype or "application/octet-stream"
        probe_id = str(probe_id)
        if not re.fullmatch(r"[^\s/]+", probe_id) or len(probe_id) > 128:
            raise HttpError(400, "invalid_probe_id", "探头号长度需 1..128 且不含空白/斜杠")
        entry = STORE.commit_upload(probe_id, staged, sha, size, content_type,
                                    self._coerce_note(note))
        base = "/api/v1/probes/" + quote_probe(str(probe_id))
        self.send_json(201, {
            "ok": True,
            "accepted": True,
            "probe_id": probe_id,
            "version": entry["version"],
            "version_id": f"{probe_id}@{entry['version']}",
            "status": "committed",
            "sha256": entry["sha256"],
            "size": entry["size"],
            "content_type": entry["content_type"],
            "committed_at": entry["committed_at"],
            "version_url": f"{base}/calibrations/{entry['version']}",
            "latest_url": f"{base}/calibrations/latest",
            "status_url": f"{base}/status",
        }, {"Location": f"{base}/calibrations/{entry['version']}"})

    def h_upload_query(self, **_kw):
        self.h_upload(probe=self.query.get("probe_id") or self.query.get("probe"))

    # ---- 回收 -------------------------------------------------------------- #

    def _read_reclaim_spec(self, path_probe: str | None) -> tuple[str, dict, bool, int]:
        probe_id = path_probe or self.query.get("probe_id") or self.query.get("probe")
        spec: dict = {}
        ctype = (self.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
        if ctype == "application/json":
            raw = self.read_body_bytes()
            if raw.strip():
                try:
                    body = json.loads(raw.decode("utf-8"))
                except json.JSONDecodeError as exc:
                    raise HttpError(400, "bad_json", f"回收参数 JSON 解析失败: {exc}")
                if isinstance(body, dict):
                    spec.update(body)
            if not probe_id:
                probe_id = spec.get("probe_id") or spec.get("probe")
        if not probe_id:
            raise HttpError(400, "missing_probe_id", "必须提供探头号（路径、query 或 JSON 字段 probe_id）")
        # query 可覆盖/补充
        for key in ("keep", "before_version", "step_delay_ms"):
            if key in self.query:
                spec[key] = self.query[key]
        if "versions" in self.query and "versions" not in spec:
            spec["versions"] = [x for x in self.query["versions"].split(",") if x]
        async_mode = bool(spec.pop("async", False)) or self.query.get("async") in ("1", "true", "yes")
        try:
            delay = int(spec.get("step_delay_ms", 0) or 0)
        except (TypeError, ValueError):
            delay = 0
        delay = max(0, min(delay, 5000))
        # 规整 policy（去掉运行参数）
        policy = {k: v for k, v in spec.items() if k in ("keep", "versions", "before_version")}
        if not policy:
            policy = {"keep": 1}  # 默认只保留最新一版，回收全部旧版
        return str(probe_id), policy, async_mode, delay

    def h_reclaim(self, probe: str, **_kw):
        probe_id, policy, async_mode, delay = self._read_reclaim_spec(probe)
        targets = STORE.select_targets(probe_id, policy)
        if not targets:
            snap = STORE.probe_snapshot(probe_id)
            self.send_json(200, {"ok": True, "probe_id": probe_id, "job_id": None,
                                 "status": "nothing_to_reclaim", "policy": policy,
                                 "reclaimed": [], "freed_bytes": 0,
                                 "message": "没有符合策略的旧版（最新版始终保留）",
                                 "latest_version": snap.get("latest_version")})
            return
        job = STORE.create_job(probe_id, targets, policy,
                               mode="async" if async_mode else "sync", step_delay_ms=delay)
        if async_mode:
            t = threading.Thread(target=self._run_job_safely, args=(job["id"], delay),
                                 name=f"reclaim-{job['id']}", daemon=True)
            t.start()
            self.send_json(202, {"ok": True, "job_id": job["id"], "status": "running",
                                 "probe_id": probe_id, "targets": targets,
                                 "job_url": f"/api/v1/jobs/{job['id']}",
                                 "message": "回收已在后台开始，期间可正常上传新表"})
            return
        finished = STORE.run_job(job["id"], step_delay_ms=delay)
        self._send_job_result(finished, status=200)

    def _send_job_result(self, job: dict, status: int = 200):
        self.send_json(status, {
            "ok": True,
            "job_id": job["id"],
            "status": job.get("status"),
            "probe_id": job.get("probe_id"),
            "policy": job.get("policy"),
            "reclaimed": job.get("reclaimed", []),
            "targets": job.get("targets", []),
            "freed_bytes": job.get("freed_bytes", 0),
            "job_url": f"/api/v1/jobs/{job['id']}",
            "time": now_iso(),
        })

    def _run_job_safely(self, job_id: str, delay: int):
        try:
            STORE.run_job(job_id, step_delay_ms=delay)
        except Exception:
            traceback.print_exc()

    def h_reclaim_query(self, **_kw):
        self.h_reclaim(probe=None)

    def h_reclaim_delete_collection(self, probe: str, **_kw):
        # DELETE /probes/{p}/calibrations 视同默认回收策略（保留最新版）
        self.query = dict(self.query)
        self.query.setdefault("keep", "1")
        self.h_reclaim(probe)

    def h_delete_version(self, probe: str, version: str, **_kw):
        v = parse_version_token(version)
        if v is None:
            raise HttpError(400, "bad_version", f"非法版本号 {version!r}")
        info = STORE.reclaim_one(probe, v)
        self.send_json(200, {"ok": True, "probe_id": probe, "reclaimed": [info],
                             "freed_bytes": info.get("freed_bytes", 0)})

    def h_get_job(self, job: str, **_kw):
        job = STORE.load_job(job)
        self.send_json(200, {"ok": True, "job": job})

    def h_list_jobs(self, **_kw):
        self.send_json(200, {"ok": True, "jobs": STORE.list_jobs()})


def quote_probe(probe_id: str) -> str:
    from urllib.parse import quote
    return quote(str(probe_id), safe="")


def _header_safe(value) -> str:
    """HTTP 头按 latin-1 编码；含非 ASCII（如中文探头号）时，把 UTF-8 字节
    映射为 latin-1 字符，使线路上实际发送 UTF-8 字节，避免 send_header 抛错。"""
    s = str(value)
    try:
        s.encode("latin-1")
        return s
    except UnicodeEncodeError:
        return s.encode("utf-8").decode("latin-1")


# --------------------------------------------------------------------------- #
# multipart 解析（仅标准库，覆盖单文件上传）
# --------------------------------------------------------------------------- #

def parse_multipart(body: bytes, boundary: bytes):
    """返回 (fields: dict[str,str], files: list[(name, data, content_type)])。"""
    fields: dict[str, str] = {}
    files: list[tuple[str, bytes, str]] = []
    delim = b"--" + boundary
    for chunk in body.split(delim):
        if not chunk or chunk in (b"--", b"--\r\n", b"\r\n", b"\r\n\r\n"):
            continue
        if chunk.startswith(b"\r\n"):
            chunk = chunk[2:]
        header_blob, sep, content = chunk.partition(b"\r\n\r\n")
        if not sep:
            continue
        if content.endswith(b"\r\n"):
            content = content[:-2]
        headers = {}
        for line in header_blob.decode("utf-8", errors="replace").split("\r\n"):
            if ":" in line:
                k, val = line.split(":", 1)
                headers[k.strip().lower()] = val.strip()
        cd = headers.get("content-disposition", "")
        name_match = re.search(r'name="([^"]*)"', cd)
        filename_match = re.search(r'filename="([^"]*)"', cd)
        name = name_match.group(1) if name_match else ""
        if filename_match is not None:
            files.append((filename_match.group(1) or name or "file", content,
                          headers.get("content-type", "application/octet-stream")))
        elif name:
            fields[name] = content.decode("utf-8", errors="replace")
    return fields, files


# --------------------------------------------------------------------------- #
# 文档 / OpenAPI（精简但可被工具与核验代理发现）
# --------------------------------------------------------------------------- #

DOCS_HTML = """<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>压力探头校准表归档 API · 离线检定站</title>
<style>
body{font-family:-apple-system,"Segoe UI",Roboto,"Noto Sans CJK SC",sans-serif;max-width:960px;margin:0 auto;padding:32px 20px;color:#1a2233;line-height:1.65}
h1{font-size:24px} h2{border-left:4px solid #2563eb;padding-left:10px;margin-top:36px;font-size:19px}
code,pre{background:#f3f5f9;border-radius:6px} code{padding:2px 6px;font-size:13px}
pre{padding:14px;overflow-x:auto;font-size:13px;border:1px solid #e2e8f0}
table{border-collapse:collapse;width:100%;font-size:14px} th,td{border:1px solid #d7deea;padding:7px 10px;text-align:left;vertical-align:top}
th{background:#f1f5fb} .ok{color:#15803d;font-weight:700} .bad{color:#b91c1c;font-weight:700} .warn{color:#b45309;font-weight:700}
</style></head><body>
<h1>离线检定站 · 压力探头校准表归档 API</h1>
<p>单实例服务，按<strong>探头号</strong>上传/下载压力探头校准表。所有写操作先落盘 fsync 再提交版本；
断电重启自动舍弃未提交半写表，并重建每个探头最新版的完整性状态。</p>
<p>服务基址：<code>http://&lt;host&gt;:8000</code>（同时监听 8080）；所有接口也带 <code>/api/v1</code> 前缀别名。
机器可读目录：<a href="/">GET /</a> ｜ <a href="/openapi.json">/openapi.json</a> ｜ <a href="/healthz">/healthz</a></p>

<h2>1. 上传校准表（落盘提交，返回版号）</h2>
<pre># 原始字节上传（最常用）：路径参数为探头号，响应返回递增 version
curl -sS -X POST http://localhost:8000/probes/P-001/calibrations \
  --data-binary @P-001_cal_v1.csv \
  -H 'Content-Type: application/octet-stream' | python3 -m json.tool

# 带客户端校验和（可选，服务端会复核）
curl -sS -X POST http://localhost:8000/probes/P-001/calibrations \
  --data-binary @table.bin -H 'X-Checksum-Sha256: &lt;sha256&gt;'

# JSON 文本 / base64
curl -sS -X POST http://localhost:8000/probes/P-001/calibrations \
  -H 'Content-Type: application/json' \
  -d '{"content":"probe,point,value\\nP-001,0,0.00","note":"首检"}'

# multipart 表单
curl -sS -X POST http://localhost:8000/probes/P-001/calibrations \
  -F 'file=@P-001_cal.csv' -F 'note=复检后新表'</pre>
<p>成功返回 <code>201</code>：<code>{"probe_id":"P-001","version":1,"status":"committed","sha256":"…","size":…,"latest_url":"…"}</code>。</p>

<h2>2. 检测台下载最新已提交表</h2>
<pre>curl -sS -D - -o P-001-latest.cal \
  http://localhost:8000/probes/P-001/calibrations/latest
# 响应头含 X-Version / X-Sha256 / X-Integrity: ok；正文即校准表字节

# 仅查状态（不下载正文）
curl -sS http://localhost:8000/probes/P-001/status
curl -sS 'http://localhost:8000/probes/P-001/calibrations/latest?meta=1'</pre>
<p>若最新版正文损坏（sha256 不符或文件缺失），下载返回 <code>409</code> 且
<code>code=PENDING_REINSPECTION</code>、<code>review_status=pending_reinspection</code>：
<span class="bad">该版待复检，服务不会用完好的上一版顶替下发</span>。
此时其他探头读写不受影响；检定员复检后 <strong>上传新表</strong>，新最新版校验通过即恢复下发。</p>

<h2>3. 查看版本与探头总览</h2>
<pre>curl -sS http://localhost:8000/probes                # 全部探头 + distribution_status
curl -sS http://localhost:8000/probes/P-001          # 档案 + 版本清单
curl -sS http://localhost:8000/probes/P-001/calibrations
curl -sS http://localhost:8000/probes/P-001/calibrations/1   # 下载/查看指定旧版（v1 或 1）</pre>

<h2>4. 回收旧版磁盘占用（不影响新表提交）</h2>
<pre># 默认策略：只保留最新 1 版，回收其余旧版（同步返回结果）
curl -sS -X POST http://localhost:8000/probes/P-001/reclaim \
  -H 'Content-Type: application/json' -d '{"keep":1}'

# 保留最新 3 版 / 回收指定版本 / 回收某版本之前的全部
curl -sS -X POST .../P-001/reclaim -d '{"keep":3}'
curl -sS -X POST .../P-001/reclaim -d '{"versions":[1,2]}'
curl -sS -X POST .../P-001/reclaim -d '{"before_version":5}'

# 后台执行（返回 202 + job_id，可轮询；回收期间仍可 POST 新表）
curl -sS -X POST .../P-001/reclaim -d '{"keep":1,"async":true}'
curl -sS http://localhost:8000/jobs/rc-xxxxxxxxxxxxxxxx

# 回收单个旧版（最新版受保护，返回 409）
curl -sS -X DELETE http://localhost:8000/probes/P-001/calibrations/1</pre>
<p>回收采用持久化状态机：作业日志 <code>data/jobs/rc-*.json</code> 与 manifest 中
<code>lifecycle: reclaiming → reclaimed</code> 先落盘再删正文；进入回收流程时一并持久化
删除前文件长度（<code>reclaim_freed_bytes</code>，正文已缺失记 0）与归属作业
（<code>reclaim_job</code>）。释放量只归实际删除该版的作业；回收中
<code>docker compose kill</code> 强停后重启，恢复流程按作业日志与 manifest 幂等续做并
补记逐版结果与 freed_bytes，不漏记也不重复计入；
已提交的新表可正常下载，待复检状态由校验重建并保留，不会出现半回收的不一致。</p>

<h2>5. 断电/强停恢复语义</h2>
<table>
<tr><th>故障时刻</th><th>重启后行为</th></tr>
<tr><td>上传写正文途中</td><td><code>probes/&lt;探头&gt;/staging/*.part</code> 全部删除，视为未提交半写表</td></tr>
<tr><td>正文改名后、manifest 提交前</td><td>孤儿 body 文件在恢复时清理（客户端未拿到版号即未提交）</td></tr>
<tr><td>最新版正文被破坏/截断/位腐</td><td>启动扫描 + 下载时校验 sha256 → 该版 <span class="bad">pending_reinspection</span>，停止下发</td></tr>
<tr><td>回收过程中强停</td><td>按作业日志/manifest 续做回收；新表与待复检状态保留</td></tr>
</table>

<h2>6. Docker Compose 启动</h2>
<pre>docker compose up -d --build
docker compose logs -f calibration-api
curl -sS http://localhost:8000/healthz
docker compose restart        # 模拟重启（数据在 ./data 绑定挂载，持久保留）
docker compose kill           # 模拟强停 SIGKILL
docker compose up -d</pre>
<p>数据目录：宿主 <code>./data</code> → 容器 <code>/data</code>：
<code>manifest.json</code>（权威状态）、<code>probes/&lt;探头目录&gt;/bodies/v00000N.cal</code>（正文）、
<code>probes/&lt;探头目录&gt;/staging/</code>（半写）、<code>jobs/</code>（回收日志）。</p>
<p>模拟正文损坏：直接改写最新版正文一个字节，例如
<code>printf '\\x00' | dd of=data/probes/P-001/bodies/v000002.cal bs=1 seek=10 conv=notrunc</code>，
随后请求 latest 即可看到 <code>PENDING_REINSPECTION</code>。</p>
</body></html>"""

OPENAPI = {
    "openapi": "3.0.3",
    "info": {
        "title": "压力探头校准表归档 API",
        "version": SERVICE_VERSION,
        "description": "单实例离线检定站：校准表上传/下载、待复检状态、旧版回收与崩溃恢复",
    },
    "servers": [
        {"url": "http://localhost:8000", "description": "Compose 主端口"},
        {"url": "http://localhost:8080", "description": "备用监听端口"},
    ],
    "paths": {
        "/healthz": {
            "get": {"summary": "健康检查", "responses": {"200": {"description": "ok"}}},
        },
        "/probes": {
            "get": {"summary": "全部探头及最新版下发状态",
                    "responses": {"200": {"description": "探头列表"}}},
        },
        "/probes/{probe_id}/status": {
            "get": {"summary": "最新版完整性与待复检状态",
                    "parameters": [{"name": "probe_id", "in": "path", "required": True, "schema": {"type": "string"}}],
                    "responses": {"200": {"description": "状态快照"}}},
        },
        "/probes/{probe_id}/calibrations": {
            "get": {"summary": "版本清单",
                    "responses": {"200": {"description": "版本列表"}}},
            "post": {
                "summary": "上传校准表，落盘提交后返回版号",
                "requestBody": {
                    "content": {
                        "application/octet-stream": {"schema": {"type": "string", "format": "binary"}},
                        "application/json": {"schema": {"type": "object",
                            "properties": {"content": {"type": "string"},
                                           "content_base64": {"type": "string"},
                                           "probe_id": {"type": "string"},
                                           "note": {"type": "string"}}}},
                        "multipart/form-data": {"schema": {"type": "object",
                            "properties": {"file": {"type": "string", "format": "binary"}}}},
                    },
                },
                "responses": {"201": {"description": "已提交，返回 version"},
                              "400": {"description": "参数/校验和错误"},
                              "413": {"description": "正文过大"}},
            },
        },
        "/probes/{probe_id}/calibrations/latest": {
            "get": {
                "summary": "下载最新已提交表；正文损坏返回 409 PENDING_REINSPECTION",
                "parameters": [{"name": "meta", "in": "query", "required": False,
                                "schema": {"type": "boolean"}, "description": "为 1 时返回状态 JSON 而非正文"}],
                "responses": {
                    "200": {"description": "校准表字节（响应头含 X-Version/X-Sha256）"},
                    "404": {"description": "探头或表不存在"},
                    "409": {"description": "最新版待复检 pending_reinspection"},
                },
            },
        },
        "/probes/{probe_id}/calibrations/{version}": {
            "get": {"summary": "下载指定版本（1 或 v1）",
                    "responses": {"200": {"description": "校准表字节"},
                                  "409": {"description": "该版待复检"},
                                  "410": {"description": "该版已回收"},
                                  "404": {"description": "版本不存在"}}},
            "delete": {"summary": "回收单个旧版（最新版受保护）",
                       "responses": {"200": {"description": "已回收"},
                                     "409": {"description": "最新版保护"}}},
        },
        "/probes/{probe_id}/reclaim": {
            "post": {"summary": "按策略回收旧版（keep/versions/before_version；async=true 后台）",
                     "responses": {"200": {"description": "同步回收完成"},
                                   "202": {"description": "后台作业已创建"},
                                   "400": {"description": "策略非法"}}},
        },
        "/jobs/{job_id}": {
            "get": {"summary": "查询回收作业进度", "responses": {"200": {"description": "作业"},
                                                                   "404": {"description": "作业不存在"}}},
        },
        "/reclaims": {
            "get": {"summary": "回收作业列表", "responses": {"200": {"description": "作业列表"}}},
        },
    },
}


# --------------------------------------------------------------------------- #
# 入口
# --------------------------------------------------------------------------- #

def healthcheck() -> int:
    import http.client
    port = int(os.environ.get("HEALTH_PORT", os.environ.get("PORT", "8000")))
    try:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
        conn.request("GET", "/healthz")
        resp = conn.getresponse()
        body = resp.read(4096)
        conn.close()
        if resp.status == 200 and b'"status":"ok"' in body.replace(b" ", b""):
            print(f"healthcheck ok ({port})")
            return 0
        print(f"healthcheck failed: HTTP {resp.status} {body[:200]!r}")
        return 1
    except Exception as exc:
        print(f"healthcheck error: {exc}")
        return 1


def parse_listen_ports() -> list[int]:
    raw = os.environ.get("LISTEN_PORTS")
    if not raw:
        raw = os.environ.get("PORT", "8000,8080")
    ports = []
    for item in str(raw).split(","):
        item = item.strip()
        if not item:
            continue
        try:
            p = int(item)
            if 1 <= p <= 65535 and p not in ports:
                ports.append(p)
        except ValueError:
            print(f"[main] 忽略非法端口配置 {item!r}", flush=True)
    return ports or [8000]


def main() -> int:
    if "--healthcheck" in sys.argv:
        return healthcheck()

    data_dir = os.environ.get("DATA_DIR", "/data")
    host = os.environ.get("HOST", "0.0.0.0")
    store = Store(data_dir)
    store.initialize()
    store.recover()
    global STORE
    STORE = store

    ports = parse_listen_ports()
    servers: list[ThreadingHTTPServer] = []
    for port in ports:
        try:
            srv = ThreadingHTTPServer((host, port), Handler)
            srv.daemon_threads = True
            thread = threading.Thread(target=srv.serve_forever,
                                      kwargs={"poll_interval": 0.25}, daemon=True,
                                      name=f"http-{port}")
            thread.start()
            servers.append(srv)
            print(f"[cal-archive] 监听 http://{host}:{port}  DATA_DIR={store.data_dir}  "
                  f"instance={store.instance_id}", flush=True)
        except OSError as exc:
            print(f"[cal-archive] 端口 {port} 绑定失败: {exc}", flush=True)
            if not servers:
                raise

    stop_event = threading.Event()

    def _handle_signal(signum, _frame):
        print(f"[cal-archive] 收到信号 {signum}，准备退出", flush=True)
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    try:
        stop_event.wait()
    except KeyboardInterrupt:
        pass
    for srv in servers:
        try:
            srv.shutdown()
            srv.server_close()
        except Exception:
            pass
    print("[cal-archive] 已停止", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
