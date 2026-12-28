import pytest

from telemetry_pipeline.migrate import MigrationError, load_migrations


def test_migrations_are_numbered_without_gaps():
    migrations = load_migrations()
    assert [m.version for m in migrations] == list(range(1, len(migrations) + 1))
    assert migrations[0].name == "0001_storage.sql"


@pytest.mark.parametrize(
    ("names", "message"),
    [
        (["0001_a.sql", "0003_c.sql"], "expected migration 0002, found 0003_c.sql"),
        (["0001_a.sql", "0001_b.sql"], "expected migration 0002, found 0001_b.sql"),
        (["1_a.sql"], "must be named like"),
    ],
)
def test_wrong_file_names_are_refused(tmp_path, names, message):
    for name in names:
        (tmp_path / name).write_text("SELECT 1")
    with pytest.raises(MigrationError, match=message):
        load_migrations(tmp_path)
