"""Pydantic 请求/响应模型（同时用于 /docs 的 OpenAPI 展示）。"""
from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator

SlotStatus = Literal["ok", "pending_check", "pending_recovery"]
SlotPhase = Literal["source_owned", "migrating", "target_owned", "empty"]
RollbackState = Literal["pending_recovery", "completed"]


# ---------------------------------------------------------------- request bodies
class KeyRequest(BaseModel):
    key: str = Field(..., min_length=1, max_length=512, description="样例键名（可含 Redis hash tag）")


class DeleteSourceRequest(KeyRequest):
    require_value_match: bool = Field(
        default=False,
        description="为 true 时，除目标端存在键外，还要求两端 value 的 sha256 一致才允许删源",
    )


class AddKeyRequest(BaseModel):
    key: str = Field(..., min_length=1, max_length=512)
    value: str | None = Field(default=None, description="缺省生成一个样例 JSON 值")
    node: Literal["node-a", "node-b"] = Field(default="node-a", description="写入哪个节点库存")


class FaultRequest(BaseModel):
    scope: Literal["slot", "node"] = Field(..., description="故障注入范围：单槽或整个节点")
    mode: Literal["block_read", "block_write", "clear"] = Field(
        ..., description="block_read=无法核实（待查）；block_write=写入报错（用于回档中断演练）；clear=解除"
    )
    slot: int | None = Field(default=None, ge=0, le=16383, description="scope=slot 时必填")
    node: Literal["node-a", "node-b"] | None = Field(
        default=None, description="scope=node 时必填；scope=slot 时指定在哪个节点上模拟故障（默认 node-b）"
    )
    reason: str | None = Field(default=None, max_length=200)

    @model_validator(mode="after")
    def _check_scope_fields(self) -> FaultRequest:
        if self.scope == "slot" and self.slot is None:
            raise ValueError("scope='slot' 时必须提供 slot（0..16383）")
        return self


class ResetRequest(BaseModel):
    reseed: bool = Field(default=True, description="清空两个节点库存与台账后重新灌入样例数据")


# ---------------------------------------------------------------- inventory items
class KeyItem(BaseModel):
    key: str
    slot: int
    value: str
    value_sha256: str
    origin_node: str
    updated_at: str


class SlotCounts(BaseModel):
    source_only: int
    target_only: int
    both: int
    source_total: int
    target_total: int


class SlotInventory(BaseModel):
    slot: int = Field(..., description="Redis Cluster 槽号 0..16383")
    status: SlotStatus = Field(
        ...,
        description="ok=三份名单已在同一时点核实；pending_check=该槽无法核实，名单为 null；"
        "pending_recovery=回档中断待恢复，该槽写入已暂停，名单为 null",
    )
    phase: SlotPhase | None = Field(default=None, description="按两边实际存在情况推导的迁槽阶段")
    reason: str | None = Field(default=None, description="status=pending_check/pending_recovery 时的原因")
    counts: SlotCounts | None = None
    rollback: dict[str, Any] | None = Field(
        default=None, description="待恢复回档作业信息（仅 pending_recovery 时非空）"
    )
    source_only: list[KeyItem] | None = Field(
        default=None, description="只在源节点 node-a 的键（尚未复制到目标）"
    )
    target_only: list[KeyItem] | None = Field(
        default=None, description="只在目标节点 node-b 的键（已删源/已归目标）"
    )
    both: list[KeyItem] | None = Field(
        default=None, description="两边都有的键（已复制、尚未删源）"
    )


class InventoryEnvelope(BaseModel):
    snapshot_id: str = Field(..., description="本次清点快照 ID")
    taken_at: str = Field(..., description="快照生成时间（UTC ISO8601）")
    cluster_version: int = Field(..., description="快照观察到的台账单调版本号")
    consistency: str = Field(
        ...,
        description="时点保证机制：全局迁移锁 + 跨库 ATTACH 单读事务",
    )
    cluster_slots: int = 16384
    tracked_slot_count: int
    slots: list[SlotInventory]


# ---------------------------------------------------------------- operation results
class KeyOperationResult(BaseModel):
    slot: int
    key: str
    action: Literal["replicate", "delete_source"]
    outcome: str = Field(..., description="replicated/already_replicated/updated/deleted")
    source_present: bool
    target_present: bool
    value_match: bool | None = None
    cluster_version: int
    inventory_url: str


class BlockedKey(BaseModel):
    key: str
    reason: str
    message: str


class SlotBulkResult(BaseModel):
    slot: int
    action: Literal["replicate_slot", "delete_source_slot"]
    attempted: int
    succeeded: list[KeyOperationResult] = []
    blocked: list[BlockedKey] = []


# ---------------------------------------------------------------- overview / meta
class NodeStatus(BaseModel):
    node: str
    role: Literal["source", "target"]
    db_path: str
    key_count: int
    slot_count: int
    node_read_fault: bool
    blocked_slots: list[int]
    node_write_fault: bool = False
    write_blocked_slots: list[int] = []


class Overview(BaseModel):
    service: str
    version: str
    cluster_slots: int
    data_dir: str
    cluster_version: int
    tracked_slot_count: int
    nodes: dict[str, NodeStatus]
    active_faults: list[dict[str, Any]]


class SlotSummary(BaseModel):
    slot: int
    phase: SlotPhase
    status: SlotStatus
    reason: str | None = None
    source_total: int
    target_total: int
    registry_state: str | None = None
    migration_started_at: str | None = None
    cutover_at: str | None = None
    has_archive: bool = False
    rollback_state: str | None = None


# ---------------------------------------------------------------- rollback
class ArchiveSummary(BaseModel):
    slot: int
    archive_id: str
    created_at: str
    cluster_version: int = Field(..., description="存档时点观察到的台账版本")
    source_node: str
    target_node: str
    source_key_count: int
    target_key_count: int


class ArchiveDetail(ArchiveSummary):
    source_keys: list[KeyItem] = Field(..., description="存档时点源端完整键值（同点读取）")
    target_keys: list[KeyItem] = Field(..., description="存档时点目标端完整键值（同点读取）")
    registry: dict[str, Any] | None = Field(..., description="存档时点的槽位台账整行")


class RollbackJobView(BaseModel):
    slot: int
    state: RollbackState = Field(..., description="pending_recovery=中断待恢复（该槽写入暂停）；completed=已回档")
    archive_id: str
    created_at: str
    updated_at: str
    finished_at: str | None = None
    last_error: str | None = None
    phase: str = Field(..., description="not_started/source_restored/target_restored/completed")


class RollbackResult(BaseModel):
    slot: int
    state: RollbackState
    archive_id: str
    resumed: bool = Field(..., description="true=本次是对待恢复作业的继续执行，false=首次回档")
    cluster_version: int
    replaced: dict[str, Any] = Field(
        ..., description="两端各自删除/写入的行数，例如 {node-a:{deleted,inserted}, ...}"
    )
    last_error: str | None = None
    inventory_url: str


class Health(BaseModel):
    status: Literal["ok"]
    service: str
    version: str
    data_dir: str
    cluster_version: int
