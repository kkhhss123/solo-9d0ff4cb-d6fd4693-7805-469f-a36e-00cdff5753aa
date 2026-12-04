"""槽位存档与回档测试：同点存档、回档替换、读不全保留原存档、
写入暂停、待恢复续作（含重启持久化）、其他槽与既有流水不受影响。
"""
from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from app.services import Drill, DrillError
from app.storage import StoreUnavailable

SLOT = 4877  # order:{batch-001}:* 四个键
SLOT_KEYS = {
    "order:{batch-001}:meta",
    "order:{batch-001}:items",
    "order:{batch-001}:payment",
    "order:{batch-001}:shipping",
}


def _inv(client: TestClient, slot: int) -> dict:
    return client.get(f"/api/inventory/slots/{slot}").json()["slots"][0]


def _names(entry: dict, list_name: str) -> set[str]:
    return {k["key"] for k in (entry.get(list_name) or [])}


def _migrate_slot_fully(client: TestClient, slot: int = SLOT) -> None:
    assert client.post(f"/api/slots/{slot}/replicate").status_code == 200
    assert client.post(f"/api/slots/{slot}/delete-source").status_code == 200


# ----------------------------------------------------------------- archive
def test_archive_captures_same_point_state_and_is_one_per_slot(client: TestClient) -> None:
    r = client.post(f"/api/slots/{SLOT}/archives")
    assert r.status_code == 200, r.text
    arc = r.json()
    assert arc["slot"] == SLOT and arc["archive_id"].startswith("arc-")
    assert arc["source_key_count"] == 4 and arc["target_key_count"] == 0
    assert {k["key"] for k in arc["source_keys"]} == SLOT_KEYS
    assert arc["target_keys"] == []
    assert arc["registry"] is not None and arc["registry"]["state"] == "source_owned"

    # 每槽一份：列表里只有一行；重复建立会覆盖（archive_id 变化）
    listing = client.get("/api/slots/archives").json()
    assert [a["slot"] for a in listing if a["slot"] == SLOT] == [SLOT]
    first_id = arc["archive_id"]
    r2 = client.post(f"/api/slots/{SLOT}/archives")
    assert r2.status_code == 200 and r2.json()["archive_id"] != first_id
    listing = client.get("/api/slots/archives").json()
    assert len([a for a in listing if a["slot"] == SLOT]) == 1
    assert client.get(f"/api/slots/{SLOT}/archives").json()["archive_id"] == r2.json()["archive_id"]


def test_archive_blocked_when_any_side_unreadable_keeps_old_archive(client: TestClient) -> None:
    good = client.post(f"/api/slots/{SLOT}/archives")
    assert good.status_code == 200
    good_id = good.json()["archive_id"]

    # 注入读故障 -> 存档 503，原存档保留
    r = client.post(
        "/api/drill/faults",
        json={"scope": "slot", "slot": SLOT, "node": "node-b", "mode": "block_read"},
    )
    assert r.status_code == 200
    bad = client.post(f"/api/slots/{SLOT}/archives")
    assert bad.status_code == 503 and bad.json()["error"] == "archive_read_incomplete"

    # 原存档原样可读
    assert client.get(f"/api/slots/{SLOT}/archives").json()["archive_id"] == good_id
    # 审计留下 blocked 记录
    events = client.get(f"/api/audit/events?slot={SLOT}").json()["events"]
    assert any(e["action"] == "slot_archive" and e["result"] == "blocked_unreadable" for e in events)

    assert client.delete("/api/drill/faults").status_code == 200
    assert client.post(f"/api/slots/{SLOT}/archives").status_code == 200


def test_rollback_without_archive_returns_404(client: TestClient) -> None:
    r = client.post(f"/api/slots/{SLOT}/rollback")
    assert r.status_code == 404 and r.json()["error"] == "archive_not_found"


# ------------------------------------------------------------- happy path
def test_rollback_after_full_cutover_restores_inventory_phase_and_version(client: TestClient) -> None:
    # 存档时点：4 键全在源端，版本 v0
    arc = client.post(f"/api/slots/{SLOT}/archives").json()
    assert arc["cluster_version"] == 0
    version_before = client.get("/health").json()["cluster_version"]

    # 之后做整槽迁移 + 补一个后来新增的键（落在别的槽，回档不得动它）
    _migrate_slot_fully(client)
    extra = client.post(
        "/api/drill/keys",
        json={"key": "rollback:extra:key-1", "value": '{"later": true}', "node": "node-b"},
    ).json()
    extra_slot = extra["slot"]
    assert extra_slot != SLOT

    cut = _inv(client, SLOT)
    assert cut["phase"] == "target_owned" and _names(cut, "target_only") == SLOT_KEYS
    version_mid = client.get("/health").json()["cluster_version"]
    assert version_mid > version_before

    # 执行回档
    r = client.post(f"/api/slots/{SLOT}/rollback")
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["state"] == "completed" and body["resumed"] is False
    assert body["archive_id"] == arc["archive_id"]
    assert body["cluster_version"] == version_mid + 1  # 成功才递增版本
    # 替换统计：源端先删 0 行插 4；目标端删掉后来迁过去的 4 行
    assert body["replaced"]["node-a"]["inserted"] == 4
    assert body["replaced"]["node-b"]["deleted"] == 4

    # 该槽退回存档时点
    entry = _inv(client, SLOT)
    assert entry["status"] == "ok" and entry["phase"] == "source_owned"
    assert _names(entry, "source_only") == SLOT_KEYS
    assert _names(entry, "both") == set() and _names(entry, "target_only") == set()
    assert entry["counts"] == {
        "source_only": 4, "target_only": 0, "both": 0, "source_total": 4, "target_total": 0
    }
    reg = client.get(f"/api/slots/{SLOT}").json()["registry"]
    assert reg["state"] == "source_owned" and reg["cutover_at"] is None

    # 其他槽不受影响：后来新增的键仍在
    other = client.get(f"/api/keys?node=node-b&slot={extra_slot}").json()
    assert {k["key"] for k in other["keys"]} == {"rollback:extra:key-1"}

    # 回档流水：既有事件保留，新增一条 slot_rollback completed
    events = client.get(f"/api/audit/events?slot={SLOT}").json()["events"]
    actions = [(e["action"], e["result"]) for e in events]
    assert ("slot_rollback", "completed") in actions
    assert ("replicate", "replicated") in actions  # 既有流水没被清掉
    rollback_event = next(e for e in events if e["action"] == "slot_rollback")
    assert rollback_event["version"] == body["cluster_version"]


def test_rollback_restores_migrating_midpoint_and_removes_later_added_slot_key(
    client: TestClient, drill: Drill
) -> None:
    # 存档时点：只复制了一个键（both=1，迁移中）
    client.post("/api/migration/replicate", json={"key": "order:{batch-001}:meta"})
    client.post(f"/api/slots/{SLOT}/archives")

    # 存档后再复制 3 键、删源 1 键，并直接向目标槽补一个“后来新增”的键
    client.post(f"/api/slots/{SLOT}/replicate")
    client.post("/api/migration/delete-source", json={"key": "order:{batch-001}:items"})
    drill.node_b.put_key(SLOT, "order:{batch-001}:late-key", '{"late":true}', origin_node="node-b")

    r = client.post(f"/api/slots/{SLOT}/rollback")
    assert r.status_code == 200
    entry = _inv(client, SLOT)
    # 回到存档时点：meta 在 both，其余 3 键在 source_only，后来新增键被清掉
    assert entry["phase"] == "migrating"
    assert _names(entry, "both") == {"order:{batch-001}:meta"}
    assert _names(entry, "source_only") == SLOT_KEYS - {"order:{batch-001}:meta"}
    assert _names(entry, "target_only") == set()
    assert drill.node_b.get_key("order:{batch-001}:late-key") is None
    reg = client.get(f"/api/slots/{SLOT}").json()["registry"]
    assert reg["state"] == "migrating" and reg["migration_started_at"] is not None


def test_completed_rollback_requires_new_archive(client: TestClient) -> None:
    client.post(f"/api/slots/{SLOT}/archives")
    assert client.post(f"/api/slots/{SLOT}/rollback").status_code == 200
    r = client.post(f"/api/slots/{SLOT}/rollback")
    assert r.status_code == 409 and r.json()["error"] == "rollback_already_completed"
    # 重新存档（新 archive_id）后开启新一轮回档
    new_arc = client.post(f"/api/slots/{SLOT}/archives").json()
    again = client.post(f"/api/slots/{SLOT}/rollback")
    assert again.status_code == 200
    assert again.json()["archive_id"] == new_arc["archive_id"]
    assert again.json()["resumed"] is False
    # 新作业已覆盖旧作业：状态接口只有一条 completed
    jobs = client.get(f"/api/slots/{SLOT}/rollback-state").json()
    assert len(jobs) == 1 and jobs[0]["state"] == "completed"
    assert jobs[0]["archive_id"] == new_arc["archive_id"]


# ------------------------------------------------------------- write pause
def test_pending_recovery_pauses_slot_writes_but_other_slots_keep_working(
    client: TestClient, drill: Drill
) -> None:
    client.post(f"/api/slots/{SLOT}/archives")
    # 在目标端注入写入故障，让回档在第二阶段中断
    drill.node_b.block_slot_write(SLOT)

    r = client.post(f"/api/slots/{SLOT}/rollback")
    assert r.status_code == 503 and r.json()["error"] == "rollback_interrupted"
    assert r.json()["state"] == "pending_recovery"

    # 清点：该槽待恢复、名单为 null；其他槽照常 ok
    inv = client.get("/api/inventory").json()
    pend = next(s for s in inv["slots"] if s["slot"] == SLOT)
    assert pend["status"] == "pending_recovery"
    assert pend["source_only"] is None and pend["target_only"] is None and pend["both"] is None
    assert pend["rollback"]["state"] == "pending_recovery"
    assert pend["rollback"]["phase"] == "source_restored"  # 源端已完成、目标端未开始
    others = [s for s in inv["slots"] if s["slot"] != SLOT]
    assert others and all(s["status"] == "ok" for s in others)

    # 单槽清点、槽位摘要同样标待恢复
    assert _inv(client, SLOT)["status"] == "pending_recovery"
    summary = next(s for s in client.get("/api/slots").json() if s["slot"] == SLOT)
    assert summary["status"] == "pending_recovery" and summary["rollback_state"] == "pending_recovery"
    assert summary["has_archive"] is True

    # 该槽的常规写入全部被暂停（409）
    blocked = client.post(
        "/api/migration/replicate", json={"key": "order:{batch-001}:meta"}
    )
    assert blocked.status_code == 409 and blocked.json()["error"] == "slot_rollback_pending"
    blocked2 = client.post(
        "/api/drill/keys", json={"key": "order:{batch-001}:meta", "node": "node-a"}
    )
    assert blocked2.status_code == 409 and blocked2.json()["error"] == "slot_rollback_pending"

    # 其他槽照常迁移
    other_inv = client.get("/api/inventory").json()
    other_slot = next(
        s["slot"] for s in other_inv["slots"]
        if s["slot"] != SLOT and s["status"] == "ok" and s["counts"]["source_total"] > 0
    )
    other_key = client.get(f"/api/keys?node=node-a&slot={other_slot}").json()["keys"][0]["key"]
    ok = client.post("/api/migration/replicate", json={"key": other_key})
    assert ok.status_code == 200

    # 回档状态接口可见待恢复作业
    jobs = client.get("/api/slots/rollback-state").json()
    job = next(j for j in jobs if j["slot"] == SLOT)
    assert job["state"] == "pending_recovery" and job["phase"] == "source_restored"
    assert job["last_error"] and "node-b" in job["last_error"]
    assert client.get(f"/api/slots/{SLOT}/rollback-state").json()[0]["state"] == "pending_recovery"


def test_resume_rollback_after_fault_cleared_completes_with_original_archive(
    client: TestClient, drill: Drill
) -> None:
    arc = client.post(f"/api/slots/{SLOT}/archives").json()
    drill.node_b.block_slot_write(SLOT)
    assert client.post(f"/api/slots/{SLOT}/rollback").status_code == 503

    # 故障解除后续作
    drill.node_b.unblock_slot_write(SLOT)
    r = client.post(f"/api/slots/{SLOT}/rollback")
    assert r.status_code == 200
    body = r.json()
    assert body["state"] == "completed" and body["resumed"] is True
    assert body["archive_id"] == arc["archive_id"]
    # 源端阶段上次已完成，本次跳过；目标端实际替换
    assert body["replaced"]["node-a"].get("skipped") is True
    assert body["replaced"]["node-b"]["inserted"] == 0  # 存档时目标端为空

    entry = _inv(client, SLOT)
    assert entry["status"] == "ok" and entry["phase"] == "source_owned"
    assert _names(entry, "source_only") == SLOT_KEYS
    # 写入暂停解除：该槽可再次迁移
    assert client.post(f"/api/slots/{SLOT}/replicate").status_code == 200
    jobs = client.get("/api/slots/rollback-state").json()
    assert next(j for j in jobs if j["slot"] == SLOT)["state"] == "completed"


def test_pending_recovery_survives_restart_and_resumes(tmp_path) -> None:
    """服务中断重启：待恢复作业从 control.sqlite3 恢复，原存档仍可续作。"""
    data_dir = tmp_path / "drill-data"
    d1 = Drill(data_dir)
    d1.seed_if_empty()
    app1 = create_app(d1)
    with TestClient(app1) as c1:
        c1.post(f"/api/slots/{SLOT}/archives")
        d1.node_b.block_slot_write(SLOT)
        r = c1.post(f"/api/slots/{SLOT}/rollback")
        assert r.status_code == 503 and r.json()["state"] == "pending_recovery"
        # 中断前源端已替换为存档（仍是 4 个源键），目标端保持迁移前原状
        assert d1.node_a.count_slot(SLOT) == 4
    d1.close()

    # 全新进程对象（模拟重启）：内存故障开关不复存在，但作业状态持久化在台账库
    d2 = Drill(data_dir)
    app2 = create_app(d2)
    with TestClient(app2) as c2:
        entry = _inv(c2, SLOT)
        assert entry["status"] == "pending_recovery"
        assert entry["rollback"]["phase"] == "source_restored"
        # 存档仍在且内容完整
        arc = c2.get(f"/api/slots/{SLOT}/archives").json()
        assert arc["source_key_count"] == 4 and arc["target_key_count"] == 0

        r2 = c2.post(f"/api/slots/{SLOT}/rollback")
        assert r2.status_code == 200 and r2.json()["resumed"] is True
        done = _inv(c2, SLOT)
        assert done["status"] == "ok" and _names(done, "source_only") == SLOT_KEYS
    d2.close()


def test_interrupted_at_source_stage_resumes_and_skips_nothing_done(tmp_path) -> None:
    """故障发生在第一阶段（源端写入）：重启后续作从源端开始，两端都实际替换。"""
    data_dir = tmp_path / "drill-data"
    d1 = Drill(data_dir)
    d1.seed_if_empty()
    app1 = create_app(d1)
    with TestClient(app1) as c1:
        c1.post(f"/api/slots/{SLOT}/archives")
        _migrate_slot_fully(c1)  # 现场变成 target_owned
        d1.node_a.block_slot_write(SLOT)  # 源端第一阶段就报错
        r = c1.post(f"/api/slots/{SLOT}/rollback")
        assert r.status_code == 503
        assert r.json()["phase"] == "not_started"
    d1.close()

    d2 = Drill(data_dir)
    app2 = create_app(d2)
    with TestClient(app2) as c2:
        entry = _inv(c2, SLOT)
        assert entry["status"] == "pending_recovery"
        # 目标端尚未被回档触碰，仍是切槽后的现场
        assert d2.node_b.count_slot(SLOT) == 4 and d2.node_a.count_slot(SLOT) == 0

        r2 = c2.post(f"/api/slots/{SLOT}/rollback")
        assert r2.status_code == 200 and r2.json()["resumed"] is True
        stats = r2.json()["replaced"]
        assert stats["node-a"]["inserted"] == 4 and "skipped" not in stats["node-a"]
        assert stats["node-b"]["deleted"] == 4
        done = _inv(c2, SLOT)
        assert _names(done, "source_only") == SLOT_KEYS
    d2.close()


def test_node_wide_write_fault_also_interrupts_rollback(client: TestClient, drill: Drill) -> None:
    client.post(f"/api/slots/{SLOT}/archives")
    drill.node_b.set_node_write_fault(True)
    r = client.post(f"/api/slots/{SLOT}/rollback")
    assert r.status_code == 503 and r.json()["state"] == "pending_recovery"
    drill.node_b.set_node_write_fault(False)
    assert client.post(f"/api/slots/{SLOT}/rollback").status_code == 200


def test_write_fault_blocks_normal_migration_too(client: TestClient, drill: Drill) -> None:
    drill.node_b.block_slot_write(SLOT)
    with pytest.raises(StoreUnavailable):
        drill.replicate_key("order:{batch-001}:meta")
    drill.node_b.unblock_slot_write(SLOT)
    # 解除后恢复正常
    assert drill.replicate_key("order:{batch-001}:meta").outcome == "replicated"


def test_archive_delete_guard_and_reset_clears_rollback_state(client: TestClient, drill: Drill) -> None:
    client.post(f"/api/slots/{SLOT}/archives")
    drill.node_b.block_slot_write(SLOT)
    client.post(f"/api/slots/{SLOT}/rollback")
    # 待恢复期间不能删存档
    r = client.delete(f"/api/slots/{SLOT}/archives")
    assert r.status_code == 409 and r.json()["error"] == "slot_rollback_pending"

    # 复位清掉存档与回档作业，数据重新播种
    reset = client.post("/api/drill/reset", json={})
    assert reset.status_code == 200
    assert client.get("/api/slots/archives").json() == []
    assert client.get("/api/slots/rollback-state").json() == []
    assert _inv(client, SLOT)["status"] == "ok"
    # 复位同时清掉了写入故障
    assert drill.node_b.slot_write_faults == set()


def test_re_archive_after_completed_job_allows_fresh_rollback(client: TestClient) -> None:
    # 首次存档 -> 回档完成
    client.post(f"/api/slots/{SLOT}/archives")
    client.post(f"/api/slots/{SLOT}/rollback")
    # 再次存档（新 archive_id）应覆盖存档，并使旧的 completed 作业可被新一轮回档取代
    new_arc = client.post(f"/api/slots/{SLOT}/archives").json()
    jobs = client.get(f"/api/slots/{SLOT}/rollback-state").json()
    # 旧作业在新回档启动前仍可见（completed），但不再阻止新存档对应的回档
    assert jobs[0]["state"] == "completed"
    r = client.post(f"/api/slots/{SLOT}/rollback")
    assert r.status_code == 200 and r.json()["archive_id"] == new_arc["archive_id"]
    assert r.json()["resumed"] is False


def test_service_layer_rollback_without_archive_raises(drill: Drill) -> None:
    with pytest.raises(DrillError) as exc:
        drill.rollback_slot(SLOT)
    assert exc.value.code == "archive_not_found" and exc.value.status_code == 404
