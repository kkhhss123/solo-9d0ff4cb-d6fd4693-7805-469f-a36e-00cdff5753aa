"""演练编排层：把两个节点的 SQLite 库存组织成迁槽流程与同点清点。

一致性模型（“三份名单须来自同一时点”）：

1. :attr:`Drill.lock` 是进程内一把可重入锁，**所有迁槽写步骤**与
   **每一次清点快照**都在同一把锁内完成 —— 清点期间不可能有任何
   复制/删源步骤插进来，三份名单对应一个线性化时点。
2. 清点读取走 :class:`~app.storage.PairSnapshot`：一条 SQLite 连接
   ATTACH 两个节点库，显式 ``BEGIN`` 后在同一读事务内读取两边同槽数据。
3. 每个快照携带台账单调版本 ``cluster_version`` 与唯一 ``snapshot_id``，
   可在测试/审计中核对时点。
4. 任一槽位的任一边库存读取被演练故障阻断或抛出 SQLite 错误时，
   该槽返回 ``status=pending_check`` 且三份名单为 ``null``（不编造），
   其余槽位照常返回。
"""
from __future__ import annotations

import json
import sqlite3
import threading
import uuid
from pathlib import Path
from typing import Any

from . import __version__
from .config import NODE_ROLES, NODE_SOURCE, NODE_TARGET
from .models import (
    ArchiveDetail,
    ArchiveSummary,
    BlockedKey,
    Health,
    InventoryEnvelope,
    KeyItem,
    KeyOperationResult,
    NodeStatus,
    Overview,
    RollbackJobView,
    RollbackResult,
    SlotBulkResult,
    SlotCounts,
    SlotInventory,
    SlotSummary,
)
from .redis_slots import key_slot, validate_slot
from .seed import SEED_KEYS, seed_slot_plan
from .storage import (
    ControlStore,
    KeyRow,
    NodeStore,
    PairSnapshot,
    StoreUnavailable,
    now_iso,
    sha256_text,
)


class DrillError(Exception):
    """可预期的演练业务错误，路由层转成对应 HTTP 状态。"""

    def __init__(self, code: str, message: str, status_code: int = 400, extra: dict[str, Any] | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code
        self.extra = extra or {}


class Drill:
    """双节点迁槽演练的门面（Facade）。一个实例对应一个数据目录。"""

    def __init__(self, data_dir: str | Path):
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.node_a = NodeStore(NODE_SOURCE, self.data_dir / "node-a.sqlite3")
        self.node_b = NodeStore(NODE_TARGET, self.data_dir / "node-b.sqlite3")
        self.control = ControlStore(self.data_dir / "control.sqlite3")
        self.lock = threading.RLock()
        # 测试用：在快照构建中插入延时（秒），默认关闭。
        self.debug_snapshot_delay = 0.0

    # ------------------------------------------------------------------ lifecycle
    def close(self) -> None:
        self.node_a.close()
        self.node_b.close()
        self.control.close()

    def _store(self, node: str) -> NodeStore:
        if node == NODE_SOURCE:
            return self.node_a
        if node == NODE_TARGET:
            return self.node_b
        raise DrillError("unknown_node", f"未知节点 {node!r}，只支持 node-a / node-b", 422)

    def _guard_slot_writable_locked(self, slot: int) -> None:
        """待恢复（回档中断）的槽暂停一切常规写入，故障解除后只能走回档恢复。"""
        job = self.control.get_rollback_job(slot)
        if job is not None and job["state"] == "pending_recovery":
            raise DrillError(
                "slot_rollback_pending",
                f"槽 {slot} 的回档中断、处于待恢复状态，已暂停该槽的迁移/补键写入；"
                "请先解除写入故障，再调用回档接口用原存档完成恢复。",
                409,
                {"slot": slot, "archive_id": job["archive_id"], "phase": job["phase"],
                 "resume_url": f"/api/slots/{slot}/rollback"},
            )

    def _seed_locked(self) -> dict[str, int]:
        for key, value in SEED_KEYS:
            slot = key_slot(key)
            self.node_a.put_key(slot, key, value, origin_node=NODE_SOURCE)
            self.control.upsert_slot(slot, state="source_owned")
        plan = seed_slot_plan()
        return {"seeded_keys": len(SEED_KEYS), "tracked_slots": len(plan)}

    def seed_if_empty(self) -> dict[str, int] | None:
        """启动时调用：两个库存都为空才灌种子（幂等）。"""
        with self.lock:
            if self.node_a.count_all() == 0 and self.node_b.count_all() == 0:
                return self._seed_locked()
            return None

    def seed(self) -> dict[str, int]:
        """幂等灌入/补齐样例键（不删除已有数据）。"""
        with self.lock:
            return self._seed_locked()

    def reset(self) -> dict[str, Any]:
        """清空两个节点库存与台账、解除故障、重新灌样例。"""
        with self.lock:
            self.node_a.reset_data()
            self.node_b.reset_data()
            self.control.reset()
            self.node_a.clear_faults()
            self.node_b.clear_faults()
            summary = self._seed_locked()
            return {"reset": True, **summary, "cluster_version": self.control.get_version()}

    # ------------------------------------------------------------------ admin data
    def add_key(self, key: str, value: str | None = None, node: str = NODE_SOURCE) -> dict[str, Any]:
        slot = key_slot(key)
        validate_slot(slot)
        if value is None:
            value = json.dumps(
                {"sample_key": key, "generated_at": now_iso()}, ensure_ascii=False, sort_keys=True
            )
        with self.lock:
            store = self._store(node)
            self._guard_slot_writable_locked(slot)
            _inserted, changed = store.put_key(slot, key, value, origin_node=node)
            self.control.upsert_slot(slot, state=None)
            version = self.control.bump_version()
            event_id = self.control.record_event(
                action="add_key",
                result="inserted" if _inserted else ("updated" if changed else "unchanged"),
                version=version,
                slot=slot,
                key=key,
                detail={"node": node, "value_sha256": sha256_text(value)},
            )
            return {
                "event_id": event_id,
                "slot": slot,
                "key": key,
                "node": node,
                "inserted": _inserted,
                "cluster_version": version,
                "inventory_url": f"/api/inventory/slots/{slot}",
            }

    # ------------------------------------------------------------- migration steps
    def _op_result(
        self,
        slot: int,
        key: str,
        action: str,
        outcome: str,
        source_present: bool,
        target_present: bool,
        version: int,
        value_match: bool | None = None,
    ) -> KeyOperationResult:
        return KeyOperationResult(
            slot=slot,
            key=key,
            action=action,  # type: ignore[arg-type]
            outcome=outcome,
            source_present=source_present,
            target_present=target_present,
            value_match=value_match,
            cluster_version=version,
            inventory_url=f"/api/inventory/slots/{slot}",
        )

    def replicate_key(self, key: str) -> KeyOperationResult:
        """第一步：把键从源节点复制到目标节点。**不删源**，可重复执行。"""
        slot = key_slot(key)
        with self.lock:
            self._guard_slot_writable_locked(slot)
            src = self.node_a.get_key(key)
            if src is None:
                tgt = self.node_b.get_key(key)
                self.control.record_event(
                    action="replicate",
                    result="blocked_source_missing",
                    version=self.control.get_version(),
                    slot=slot,
                    key=key,
                    detail={"target_present": tgt is not None},
                )
                raise DrillError(
                    "source_key_missing",
                    f"源节点 node-a 中不存在键 {key!r}；若已删源迁完，请直接清点目标槽位",
                    404,
                    {"key": key, "slot": slot, "target_present": tgt is not None},
                )

            tgt = self.node_b.get_key(key)
            value_match = tgt is not None and tgt.value_sha256 == src.value_sha256
            if tgt is not None and value_match:
                outcome = "already_replicated"
                version = self.control.get_version()
            else:
                self.node_b.put_key(slot, key, src.value, origin_node=NODE_SOURCE)
                outcome = "replicated" if tgt is None else "updated"
                self.control.mark_migration_started(slot)
                version = self.control.bump_version()

            self.control.record_event(
                action="replicate",
                result=outcome,
                version=version,
                slot=slot,
                key=key,
                detail={"value_sha256": src.value_sha256, "value_match": value_match},
            )
            result = self._op_result(
                slot,
                key,
                "replicate",
                outcome,
                source_present=True,  # 复制绝不删源
                target_present=True,
                version=version,
                value_match=value_match if tgt is not None else True,
            )
            return result

    def delete_source_key(self, key: str, require_value_match: bool = False) -> KeyOperationResult:
        """第二步：删除源节点上的键。守卫：目标端必须已有该键。"""
        slot = key_slot(key)
        with self.lock:
            self._guard_slot_writable_locked(slot)
            src = self.node_a.get_key(key)
            if src is None:
                raise DrillError(
                    "source_key_missing",
                    f"源节点 node-a 中不存在键 {key!r}（可能已经删源）",
                    404,
                    {"key": key, "slot": slot},
                )

            tgt = self.node_b.get_key(key)
            if tgt is None:
                version = self.control.get_version()
                self.control.record_event(
                    action="delete_source",
                    result="blocked_target_missing",
                    version=version,
                    slot=slot,
                    key=key,
                    detail={"reason": "target has no key"},
                )
                raise DrillError(
                    "target_key_missing",
                    f"目标节点 node-b 尚无键 {key!r}：按演练规则“目标端有键才能删源”，"
                    "本次删源被拒绝，源键保持不变。请先调用复制步骤。",
                    409,
                    {"key": key, "slot": slot, "code": "target_key_missing"},
                )

            value_match = tgt.value_sha256 == src.value_sha256
            if require_value_match and not value_match:
                self.control.record_event(
                    action="delete_source",
                    result="blocked_value_mismatch",
                    version=self.control.get_version(),
                    slot=slot,
                    key=key,
                    detail={"source_sha256": src.value_sha256, "target_sha256": tgt.value_sha256},
                )
                raise DrillError(
                    "target_value_mismatch",
                    f"目标端虽有键 {key!r}，但 value 校验和与源端不一致；"
                    "已拒绝删源，请重新复制后再试。",
                    409,
                    {
                        "key": key,
                        "slot": slot,
                        "source_sha256": src.value_sha256,
                        "target_sha256": tgt.value_sha256,
                    },
                )

            self.node_a.delete_key(key)
            version = self.control.bump_version()
            remaining_source = self.node_a.count_slot(slot)
            if remaining_source == 0:
                self.control.mark_cutover(slot)
            self.control.record_event(
                action="delete_source",
                result="deleted",
                version=version,
                slot=slot,
                key=key,
                detail={"value_match": value_match, "source_keys_remaining_in_slot": remaining_source},
            )
            return self._op_result(
                slot,
                key,
                "delete_source",
                "deleted",
                source_present=False,
                target_present=True,
                version=version,
                value_match=value_match,
            )

    def replicate_slot(self, slot: int) -> SlotBulkResult:
        """整槽复制：把源端该槽的全部键逐个复制到目标（分步操作的批量入口）。"""
        validate_slot(slot)
        with self.lock:
            self._guard_slot_writable_locked(slot)
            keys = [row.key for row in self.node_a.list_slot(slot)]
            results = [self.replicate_key(key) for key in keys]
            return SlotBulkResult(
                slot=slot,
                action="replicate_slot",
                attempted=len(keys),
                succeeded=results,
            )

    def delete_source_slot(self, slot: int) -> SlotBulkResult:
        """整槽删源：逐键执行“目标有键才删”的守卫；未满足的键列入 blocked。"""
        validate_slot(slot)
        with self.lock:
            self._guard_slot_writable_locked(slot)
            keys = [row.key for row in self.node_a.list_slot(slot)]
            succeeded: list[KeyOperationResult] = []
            blocked: list[BlockedKey] = []
            for key in keys:
                try:
                    succeeded.append(self.delete_source_key(key))
                except DrillError as exc:
                    if exc.code == "target_key_missing":
                        blocked.append(
                            BlockedKey(key=key, reason=exc.code, message=exc.message)
                        )
                    else:
                        raise
            return SlotBulkResult(
                slot=slot,
                action="delete_source_slot",
                attempted=len(keys),
                succeeded=succeeded,
                blocked=blocked,
            )

    # --------------------------------------------------------- slot archive/rollback
    @staticmethod
    def _row_to_item(row: KeyRow) -> KeyItem:
        return KeyItem(
            key=row.key,
            slot=row.slot,
            value=row.value,
            value_sha256=row.value_sha256,
            origin_node=row.origin_node,
            updated_at=row.updated_at,
        )

    def _job_view_locked(self, job: dict[str, Any]) -> RollbackJobView:
        return RollbackJobView(
            slot=int(job["slot"]),
            state=job["state"],  # type: ignore[arg-type]
            archive_id=job["archive_id"],
            created_at=job["created_at"],
            updated_at=job["updated_at"],
            finished_at=job.get("finished_at"),
            last_error=job.get("last_error"),
            phase=job["phase"],
        )

    def rollback_state(self, slot: int | None = None) -> list[RollbackJobView]:
        """查看回档作业（默认全部；给 slot 只看该槽，无作业返回空列表）。"""
        with self.lock:
            if slot is not None:
                validate_slot(slot)
                job = self.control.get_rollback_job(slot)
                return [self._job_view_locked(job)] if job else []
            return [self._job_view_locked(j) for j in self.control.list_rollback_jobs()]

    def list_archives(self) -> list[ArchiveSummary]:
        with self.lock:
            return [
                ArchiveSummary(
                    slot=a["slot"],
                    archive_id=a["archive_id"],
                    created_at=a["created_at"],
                    cluster_version=a["cluster_version"],
                    source_node=a["source_node"],
                    target_node=a["target_node"],
                    source_key_count=a["source_key_count"],
                    target_key_count=a["target_key_count"],
                )
                for a in self.control.list_archives()
            ]

    def get_archive(self, slot: int) -> ArchiveDetail:
        validate_slot(slot)
        with self.lock:
            archive = self.control.get_archive(slot)
            if archive is None:
                raise DrillError(
                    "archive_not_found",
                    f"槽 {slot} 还没有存档；请先 POST /api/slots/{slot}/archives 建立存档。",
                    404,
                    {"slot": slot},
                )
            return ArchiveDetail(
                slot=archive["slot"],
                archive_id=archive["archive_id"],
                created_at=archive["created_at"],
                cluster_version=archive["cluster_version"],
                source_node=archive["source_node"],
                target_node=archive["target_node"],
                source_key_count=archive["source_key_count"],
                target_key_count=archive["target_key_count"],
                source_keys=[self._row_to_item(KeyRow(**k)) for k in archive["source_keys"]],
                target_keys=[self._row_to_item(KeyRow(**k)) for k in archive["target_keys"]],
                registry=archive["registry"],
            )

    def create_slot_archive(self, slot: int) -> ArchiveDetail:
        """为一个槽建立（或覆盖）存档：同一时点读全两端键值 + 槽位台账。

        - 两端名单通过 :class:`PairSnapshot` 在**同一读事务**里读取（同点）；
        - 任一端读不全（演练读故障/真实 SQLite 错误）→ 整体失败，**保留原存档**；
        - 每槽只留一份存档：重复建立按 slot 覆盖旧存档。
        """
        validate_slot(slot)
        with self.lock:
            # PairSnapshot 走独立连接，不经过 NodeStore 故障开关；与清点一致，先显式判故障
            unreadable = self._block_reason(slot)
            if unreadable is not None:
                self.control.record_event(
                    action="slot_archive",
                    result="blocked_unreadable",
                    version=self.control.get_version(),
                    slot=slot,
                    detail={"reason": unreadable},
                )
                raise DrillError(
                    "archive_read_incomplete",
                    f"槽 {slot} 至少有一端库存无法核实，本次存档未建立/未覆盖，原存档（如有）保留。",
                    503,
                    {"slot": slot, "reason": unreadable},
                )
            try:
                with PairSnapshot(self.node_a.path, self.node_b.path) as snap:
                    snap.begin()
                    try:
                        source_rows = snap.read_slot(NODE_SOURCE, slot)
                        target_rows = snap.read_slot(NODE_TARGET, slot)
                    except (sqlite3.Error, StoreUnavailable) as exc:
                        snap.rollback()
                        # 读不全：不触碰 slot_archives，原存档原样保留
                        self.control.record_event(
                            action="slot_archive",
                            result="blocked_unreadable",
                            version=self.control.get_version(),
                            slot=slot,
                            detail={"reason": str(exc)},
                        )
                        raise DrillError(
                            "archive_read_incomplete",
                            f"槽 {slot} 至少有一端库存无法核实，本次存档未建立/未覆盖，原存档（如有）保留。",
                            503,
                            {"slot": slot, "reason": str(exc)},
                        )
                    snap.commit()
            except sqlite3.Error as exc:  # 连接/ATTACH 阶段的真实库错误
                self.control.record_event(
                    action="slot_archive",
                    result="blocked_unreadable",
                    version=self.control.get_version(),
                    slot=slot,
                    detail={"reason": f"{type(exc).__name__}: {exc}"},
                )
                raise DrillError(
                    "archive_read_incomplete",
                    f"槽 {slot} 库存读取失败，本次存档未建立/未覆盖，原存档（如有）保留。",
                    503,
                    {"slot": slot, "reason": f"{type(exc).__name__}: {exc}"},
                )

            payload = {
                "slot": slot,
                "archive_id": "arc-" + uuid.uuid4().hex[:12],
                "created_at": now_iso(),
                "cluster_version": self.control.get_version(),
                "source_node": NODE_SOURCE,
                "target_node": NODE_TARGET,
                "source_keys": [r.to_dict() for r in source_rows],
                "target_keys": [r.to_dict() for r in target_rows],
                "registry": self.control.get_slot(slot),
            }
            self.control.save_archive(payload)
            self.control.record_event(
                action="slot_archive",
                result="created",
                version=self.control.get_version(),
                slot=slot,
                detail={
                    "archive_id": payload["archive_id"],
                    "source_keys": len(source_rows),
                    "target_keys": len(target_rows),
                    "cluster_version": payload["cluster_version"],
                },
            )
            return self.get_archive(slot)

    def delete_slot_archive(self, slot: int) -> dict[str, Any]:
        validate_slot(slot)
        with self.lock:
            job = self.control.get_rollback_job(slot)
            if job is not None and job["state"] == "pending_recovery":
                raise DrillError(
                    "slot_rollback_pending",
                    f"槽 {slot} 有待恢复的回档作业，存档正用于恢复，不能删除。",
                    409,
                    {"slot": slot},
                )
            removed = self.control.delete_archive(slot)
            self.control.record_event(
                action="slot_archive",
                result="deleted" if removed else "not_found",
                version=self.control.get_version(),
                slot=slot,
            )
            return {"slot": slot, "deleted": removed}

    def rollback_slot(self, slot: int) -> RollbackResult:
        """用存档把一个槽退回存档时点；中断后重入即续作（待恢复）。

        阶段（进度持久化在 ``rollback_jobs``，服务重启不丢）：
        ``not_started → source_restored → target_restored → completed``。

        1. 存档缺失 → 404；该槽有待恢复作业时，同接口用**原存档**继续；
        2. 逐端在单事务内用存档替换该槽库存：删除后来新增的键、写回存档键值，
           其他槽一律不动；
        3. 两端都替换成功后，用存档整行替换槽位台账（迁移阶段一并回退）；
        4. 成功才递增 ``cluster_version``、记一条 ``slot_rollback`` 回档流水，
           既有流水全部保留；
        5. 任一端写入报错/进程中断：作业留在 ``pending_recovery``，已完成的端
           保持替换后状态、未完成的端保持原状，重入时跳过已完成阶段续作。
        """
        validate_slot(slot)
        with self.lock:
            archive = self.control.get_archive(slot)
            if archive is None:
                raise DrillError(
                    "archive_not_found",
                    f"槽 {slot} 没有可用存档，无法回档；请先 POST /api/slots/{slot}/archives。",
                    404,
                    {"slot": slot},
                )

            existing = self.control.get_rollback_job(slot)
            if (
                existing is not None
                and existing["state"] == "completed"
                and existing["archive_id"] == archive["archive_id"]
            ):
                # 同一存档已回档完成：不自动重放；重新存档会开启新一轮回档
                raise DrillError(
                    "rollback_already_completed",
                    f"槽 {slot} 已用该存档回档完成；如需再次回档，请先重新建立存档再调用。",
                    409,
                    {"slot": slot, "archive_id": existing["archive_id"]},
                )

            resumed = existing is not None and existing["state"] == "pending_recovery"
            phase = existing["phase"] if resumed else "not_started"
            job = {
                "slot": slot,
                "archive_id": archive["archive_id"],
                "state": "pending_recovery",
                "created_at": existing["created_at"] if resumed else now_iso(),
                "updated_at": now_iso(),
                "finished_at": None,
                "last_error": existing.get("last_error") if resumed else None,
                "phase": phase,
            }
            if not resumed:
                self.control.upsert_rollback_job(job)

            source_snapshot = [KeyRow(**k) for k in archive["source_keys"]]
            target_snapshot = [KeyRow(**k) for k in archive["target_keys"]]
            replaced: dict[str, dict[str, int]] = {}

            def _mark(phase_next: str, error: str | None = None) -> None:
                job["phase"] = phase_next
                job["updated_at"] = now_iso()
                job["last_error"] = error
                self.control.upsert_rollback_job(job)

            def _restore(store: NodeStore, snapshot: list[KeyRow], phase_done: str) -> None:
                if job["phase"] in {phase_done, "target_restored", "completed"}:
                    replaced[store.node_id] = {"deleted": 0, "inserted": 0, "skipped": True}
                    return
                try:
                    stats = store.replace_slot_keys(slot, snapshot)
                except (sqlite3.Error, StoreUnavailable) as exc:
                    _mark(job["phase"], f"{store.node_id}: {type(exc).__name__}: {exc}")
                    raise DrillError(
                        "rollback_interrupted",
                        f"槽 {slot} 回档在 {store.node_id} 写入时中断，已标记为待恢复；"
                        "该槽写入已暂停，故障解除后重新调用本接口即可用原存档续作。",
                        503,
                        self._pending_extra_locked(slot, str(exc)),
                    )
                replaced[store.node_id] = stats
                _mark(phase_done)

            # 阶段一：源端；阶段二：目标端（各自单事务原子替换）
            _restore(self.node_a, source_snapshot, "source_restored")
            _restore(self.node_b, target_snapshot, "target_restored")

            # 阶段三：槽位台账整行回到存档时点（迁移阶段/started/cutover 一并回退）
            self.control.replace_slot_registry(slot, archive["registry"])

            version = self.control.bump_version()
            job["state"] = "completed"
            job["phase"] = "completed"
            job["finished_at"] = now_iso()
            job["updated_at"] = now_iso()
            job["last_error"] = None
            self.control.upsert_rollback_job(job)
            self.control.record_event(
                action="slot_rollback",
                result="completed",
                version=version,
                slot=slot,
                detail={
                    "archive_id": archive["archive_id"],
                    "resumed": resumed,
                    "replaced": replaced,
                    "archive_cluster_version": archive["cluster_version"],
                },
            )
            return RollbackResult(
                slot=slot,
                state="completed",
                archive_id=archive["archive_id"],
                resumed=resumed,
                cluster_version=version,
                replaced=replaced,
                inventory_url=f"/api/inventory/slots/{slot}",
            )

    def _pending_extra_locked(self, slot: int, error: str) -> dict[str, Any]:
        job = self.control.get_rollback_job(slot)
        return {
            "slot": slot,
            "state": "pending_recovery",
            "archive_id": job["archive_id"] if job else None,
            "phase": job["phase"] if job else None,
            "last_error": error,
            "resume_url": f"/api/slots/{slot}/rollback",
        }

    # ------------------------------------------------------------- fault injection
    def _block_reason(self, slot: int) -> str | None:
        if self.node_a.node_read_fault:
            return "node_read_fault:node-a（演练注入：源节点库存读取不可核实）"
        if self.node_b.node_read_fault:
            return "node_read_fault:node-b（演练注入：目标节点库存读取不可核实）"
        if slot in self.node_a.slot_faults:
            return "slot_read_fault:node-a（演练注入：源端该槽库存无法核实）"
        if slot in self.node_b.slot_faults:
            return "slot_read_fault:node-b（演练注入：目标端该槽库存无法核实）"
        return None

    def apply_fault(
        self,
        scope: str,
        mode: str,
        slot: int | None = None,
        node: str | None = None,
        reason: str | None = None,
    ) -> dict[str, Any]:
        with self.lock:
            if mode == "clear":
                if scope == "node" and node is not None:
                    store = self._store(node)
                    store.set_node_read_fault(False)
                    store.set_node_write_fault(False)
                elif scope == "slot" and slot is not None:
                    s = validate_slot(slot)
                    targets = [node] if node else [NODE_SOURCE, NODE_TARGET]
                    for n in targets:
                        store = self._store(n)
                        store.unblock_slot(s)
                        store.unblock_slot_write(s)
                else:
                    self.node_a.clear_faults()
                    self.node_b.clear_faults()
                result = "cleared"
            elif mode == "block_write":
                if scope == "node":
                    n = node or NODE_TARGET
                    self._store(n).set_node_write_fault(True)
                else:
                    if slot is None:
                        raise DrillError(
                            "invalid_fault_request",
                            "scope='slot' 的故障注入必须指定 slot",
                            422,
                        )
                    s = validate_slot(slot)
                    n = node or NODE_TARGET
                    self._store(n).block_slot_write(s)
                result = "write_blocked"
            else:
                if scope == "node":
                    n = node or NODE_TARGET
                    self._store(n).set_node_read_fault(True)
                else:
                    if slot is None:
                        raise DrillError(
                            "invalid_fault_request",
                            "scope='slot' 的故障注入必须指定 slot",
                            422,
                        )
                    s = validate_slot(slot)
                    n = node or NODE_TARGET
                    self._store(n).block_slot(s)
                result = "blocked"
            self.control.record_event(
                action="drill_fault",
                result=result,
                version=self.control.get_version(),
                slot=slot,
                key=None,
                detail={"scope": scope, "node": node, "reason": reason},
            )
            return self.fault_state()

    def fault_state(self) -> dict[str, Any]:
        return {
            "node-a": self.node_a.fault_state(),
            "node-b": self.node_b.fault_state(),
            "active_faults": self.active_faults(),
        }

    def active_faults(self) -> list[dict[str, Any]]:
        faults: list[dict[str, Any]] = []
        for store in (self.node_a, self.node_b):
            if store.node_read_fault:
                faults.append(
                    {"scope": "node", "node": store.node_id, "slot": None, "mode": "block_read",
                     "reason": "simulated node read fault"}
                )
            if store.node_write_fault:
                faults.append(
                    {"scope": "node", "node": store.node_id, "slot": None, "mode": "block_write",
                     "reason": "simulated node write fault"}
                )
            for slot in sorted(store.slot_faults):
                faults.append(
                    {"scope": "slot", "node": store.node_id, "slot": slot, "mode": "block_read",
                     "reason": "simulated per-slot read fault"}
                )
            for slot in sorted(store.slot_write_faults):
                faults.append(
                    {"scope": "slot", "node": store.node_id, "slot": slot, "mode": "block_write",
                     "reason": "simulated per-slot write fault"}
                )
        return faults

    # ------------------------------------------------------------------ inventory
    def _tracked_slots_locked(self, snap: PairSnapshot) -> list[int]:
        slots: set[int] = {row["slot"] for row in self.control.all_slots()}
        slots.update(a["slot"] for a in self.control.list_archives())
        slots.update(j["slot"] for j in self.control.list_rollback_jobs())
        slots.update(snap.read_slots(NODE_SOURCE))
        slots.update(snap.read_slots(NODE_TARGET))
        return sorted(s for s in slots if 0 <= s < 16384)

    @staticmethod
    def _derive_phase(source_total: int, target_total: int, registry: dict[str, Any] | None) -> str:
        if source_total == 0 and target_total == 0:
            return "empty"
        if source_total > 0 and target_total == 0:
            return "source_owned"
        if source_total == 0 and target_total > 0:
            return "target_owned"
        return "migrating"

    def _build_slot_inventory_locked(self, slot: int, snap: PairSnapshot) -> SlotInventory:
        registry = self.control.get_slot(slot)
        rollback_job = self.control.get_rollback_job(slot)
        if rollback_job is not None and rollback_job["state"] == "pending_recovery":
            # 回档中断待恢复：只显示“待恢复”，不返回可能处于半程的名单
            return SlotInventory(
                slot=slot,
                status="pending_recovery",
                phase=(registry or {}).get("state") if (registry or {}).get("state") in
                {"source_owned", "migrating", "target_owned"} else None,
                reason=(
                    f"rollback_pending_recovery（回档中断，阶段={rollback_job['phase']}，"
                    f"该槽写入已暂停；最近错误：{rollback_job.get('last_error') or '无'}）"
                ),
                rollback=self._job_view_locked(rollback_job).model_dump(),
            )
        blocked_reason = self._block_reason(slot)
        if blocked_reason is not None:
            return SlotInventory(
                slot=slot,
                status="pending_check",
                phase=(registry or {}).get("state") if (registry or {}).get("state") in
                {"source_owned", "migrating", "target_owned"} else None,
                reason=blocked_reason,
            )

        try:
            source_rows = snap.read_slot(NODE_SOURCE, slot)
            target_rows = snap.read_slot(NODE_TARGET, slot)
        except sqlite3.Error as exc:  # 真实读库异常同样落到“待查”
            return SlotInventory(
                slot=slot,
                status="pending_check",
                phase=None,
                reason=f"sqlite_error:{type(exc).__name__}: {exc}",
            )
        except StoreUnavailable as exc:
            return SlotInventory(slot=slot, status="pending_check", phase=None, reason=str(exc))

        source_map = {row.key: row for row in source_rows}
        target_map = {row.key: row for row in target_rows}
        source_keys = set(source_map)
        target_keys = set(target_map)

        only_source = sorted(source_keys - target_keys)
        only_target = sorted(target_keys - source_keys)
        both = sorted(source_keys & target_keys)

        phase = self._derive_phase(len(source_rows), len(target_rows), registry)
        if self.debug_snapshot_delay:
            import time

            time.sleep(self.debug_snapshot_delay)

        return SlotInventory(
            slot=slot,
            status="ok",
            phase=phase,
            counts=SlotCounts(
                source_only=len(only_source),
                target_only=len(only_target),
                both=len(both),
                source_total=len(source_rows),
                target_total=len(target_rows),
            ),
            source_only=[KeyItem(**source_map[k].to_dict()) for k in only_source],
            target_only=[KeyItem(**target_map[k].to_dict()) for k in only_target],
            both=[KeyItem(**source_map[k].to_dict()) for k in both],
        )

    def inventory(self, slot: int | None = None) -> InventoryEnvelope:
        """同点清点：slot=None 清点全部已跟踪槽，否则只清点指定槽。"""
        with self.lock:
            if slot is not None:
                validate_slot(slot)
                requested_slots = [slot]
            else:
                requested_slots = None

            version = self.control.get_version()
            snapshot_id = "snap-" + uuid.uuid4().hex[:12]
            taken_at = now_iso()

            with PairSnapshot(self.node_a.path, self.node_b.path) as snap:
                snap.begin()
                if requested_slots is None:
                    slots = self._tracked_slots_locked(snap)
                else:
                    slots = requested_slots
                entries = [self._build_slot_inventory_locked(s, snap) for s in slots]
                snap.commit()

            return InventoryEnvelope(
                snapshot_id=snapshot_id,
                taken_at=taken_at,
                cluster_version=version,
                consistency="global_reentrant_lock + ATTACH dual-DB single read transaction",
                cluster_slots=16384,
                tracked_slot_count=len(entries),
                slots=entries,
            )

    # ------------------------------------------------------------------ views
    def slot_summaries(self) -> list[SlotSummary]:
        with self.lock:
            slots: set[int] = {r["slot"] for r in self.control.all_slots()}
            slots.update(self.node_a.list_slots())
            slots.update(self.node_b.list_slots())
            result: list[SlotSummary] = []
            for slot in sorted(slots):
                registry = self.control.get_slot(slot)
                reason = self._block_reason(slot)
                source_total = self.node_a.count_slot(slot)
                target_total = self.node_b.count_slot(slot)
                job = self.control.get_rollback_job(slot)
                has_archive = self.control.get_archive(slot) is not None
                rollback_state = job["state"] if job else None
                if job is not None and job["state"] == "pending_recovery":
                    result.append(
                        SlotSummary(
                            slot=slot,
                            status="pending_recovery",
                            phase="empty",
                            reason=(
                                f"rollback_pending_recovery（阶段={job['phase']}，"
                                f"最近错误：{job.get('last_error') or '无'}）"
                            ),
                            source_total=source_total,
                            target_total=target_total,
                            registry_state=(registry or {}).get("state"),
                            migration_started_at=(registry or {}).get("migration_started_at"),
                            cutover_at=(registry or {}).get("cutover_at"),
                            has_archive=has_archive,
                            rollback_state=rollback_state,
                        )
                    )
                elif reason is not None:
                    result.append(
                        SlotSummary(
                            slot=slot,
                            status="pending_check",
                            phase="empty",
                            reason=reason,
                            source_total=source_total,
                            target_total=target_total,
                            registry_state=(registry or {}).get("state"),
                            migration_started_at=(registry or {}).get("migration_started_at"),
                            cutover_at=(registry or {}).get("cutover_at"),
                            has_archive=has_archive,
                            rollback_state=rollback_state,
                        )
                    )
                else:
                    result.append(
                        SlotSummary(
                            slot=slot,
                            status="ok",
                            phase=self._derive_phase(source_total, target_total, registry),
                            source_total=source_total,
                            target_total=target_total,
                            registry_state=(registry or {}).get("state"),
                            migration_started_at=(registry or {}).get("migration_started_at"),
                            cutover_at=(registry or {}).get("cutover_at"),
                            has_archive=has_archive,
                            rollback_state=rollback_state,
                        )
                    )
            return result

    def list_keys(self, node: str, slot: int | None = None, key: str | None = None) -> list[dict[str, Any]]:
        store = self._store(node)
        if slot is not None:
            validate_slot(slot)
        return [row.to_dict() for row in store.list_keys(slot=slot, key=key)]

    def list_events(self, slot: int | None = None, key: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        return self.control.list_events(slot=slot, key=key, limit=limit)

    def health(self) -> Health:
        return Health(
            status="ok",
            service="redis-slot-migration-drill",
            version=__version__,
            data_dir=str(self.data_dir),
            cluster_version=self.control.get_version(),
        )

    def overview(self) -> Overview:
        with self.lock:
            nodes = {
                NODE_SOURCE: NodeStatus(
                    node=NODE_SOURCE,
                    role=NODE_ROLES[NODE_SOURCE],
                    db_path=str(self.node_a.path),
                    key_count=self.node_a.count_all(),
                    slot_count=len(self.node_a.list_slots()),
                    node_read_fault=self.node_a.node_read_fault,
                    blocked_slots=sorted(self.node_a.slot_faults),
                    node_write_fault=self.node_a.node_write_fault,
                    write_blocked_slots=sorted(self.node_a.slot_write_faults),
                ),
                NODE_TARGET: NodeStatus(
                    node=NODE_TARGET,
                    role=NODE_ROLES[NODE_TARGET],
                    db_path=str(self.node_b.path),
                    key_count=self.node_b.count_all(),
                    slot_count=len(self.node_b.list_slots()),
                    node_read_fault=self.node_b.node_read_fault,
                    blocked_slots=sorted(self.node_b.slot_faults),
                    node_write_fault=self.node_b.node_write_fault,
                    write_blocked_slots=sorted(self.node_b.slot_write_faults),
                ),
            }
            tracked = {r["slot"] for r in self.control.all_slots()}
            tracked.update(a["slot"] for a in self.control.list_archives())
            tracked.update(j["slot"] for j in self.control.list_rollback_jobs())
            tracked.update(self.node_a.list_slots())
            tracked.update(self.node_b.list_slots())
            return Overview(
                service="redis-slot-migration-drill",
                version=__version__,
                cluster_slots=16384,
                data_dir=str(self.data_dir),
                cluster_version=self.control.get_version(),
                tracked_slot_count=len(tracked),
                nodes=nodes,
                active_faults=self.active_faults(),
            )
