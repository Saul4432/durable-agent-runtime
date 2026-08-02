import dagr


def test_all_exports_exist() -> None:
    for name in dagr.__all__:
        assert hasattr(dagr, name), f"dagr.{name} missing"


def test_version_is_semver() -> None:
    assert all(p.isdigit() for p in dagr.__version__.split("."))


def test_ensure_same_workflow_guard() -> None:
    import pytest

    from dagr import WorkflowMismatch, ensure_same_workflow

    ensure_same_workflow("refund", "refund")  # matches: no raise
    with pytest.raises(WorkflowMismatch):
        ensure_same_workflow("refund", "other")


def test_sqlite_store_close_is_safe() -> None:
    from dagr import SqliteStore

    store = SqliteStore(":memory:")
    store.close()  # must not raise
