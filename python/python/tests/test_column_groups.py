# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Python entry points for persisted column groups and multi-bucket writes."""

import os
from pathlib import Path

import lance
import pyarrow as pa
import pyarrow.compute as pc
import pytest
from lance import ColumnGroupSpec, DatasetBasePath


def _require_unstable_column_groups() -> None:
    if os.environ.get("LANCE_ENABLE_UNSTABLE_COLUMN_GROUP_MANIFEST") != "1":
        pytest.skip("column-group manifests are an unstable feature")


def test_write_dataset_default_has_no_column_groups(tmp_path):
    table = pa.table({"a": range(4)})
    dataset = lance.write_dataset(table, tmp_path / "plain.lance")
    assert dataset.list_column_groups() == []


def test_write_dataset_column_groups_auto(tmp_path):
    _require_unstable_column_groups()
    table = pa.table({f"c{i}": list(range(4)) for i in range(16)})
    dataset = lance.write_dataset(table, tmp_path / "auto.lance", column_groups="auto")
    groups = dataset.list_column_groups()
    assert groups
    assert all(group["base_id"] is None for group in groups)
    assert dataset.to_table() == table


def test_write_dataset_column_groups_with_reader_and_bases(tmp_path):
    _require_unstable_column_groups()
    base1 = tmp_path / "base1"
    base2 = tmp_path / "base2"
    base1.mkdir()
    base2.mkdir()
    uri = str(tmp_path / "grouped.lance")
    table = pa.table(
        {
            "id": list(range(16)),
            "a": [i * 2 for i in range(16)],
            "b": [i * 3 for i in range(16)],
        }
    )
    dataset = lance.write_dataset(
        table,
        uri,
        max_rows_per_file=8,
        column_groups=2,
        initial_bases=[
            DatasetBasePath(str(base1), name="base1", id=1),
            DatasetBasePath(str(base2), name="base2", id=2),
        ],
    )
    initial_groups = dataset.list_column_groups()
    assert len(initial_groups) == 2
    assert all(group["base_id"] is None for group in initial_groups)

    dataset.add_columns_with_groups(
        {"tl_sql": "a * 10"},
        "traffic_light",
        "v1",
        mode="new_generation",
        base_id=1,
    )

    external = pa.table(
        {
            "tl_ext_a": [i % 2 for i in range(16)],
            "tl_ext_b": [i % 5 for i in range(16)],
        }
    )
    dataset.add_columns_with_groups(
        external.to_reader(),
        "external_labels",
        "v1",
        mode="new_generation",
        columns=["tl_ext_a", "tl_ext_b"],
        base_id=2,
    )

    named = {
        group["name"]: group
        for group in dataset.list_column_groups()
        if group["name"] is not None
    }
    assert set(named) == {"traffic_light", "external_labels"}
    assert named["traffic_light"]["base_id"] == 1
    assert named["traffic_light"]["field_names"] == ["tl_sql"]
    assert named["external_labels"]["base_id"] == 2
    assert set(named["external_labels"]["field_names"]) == {
        "tl_ext_a",
        "tl_ext_b",
    }

    values = dataset.to_table().to_pydict()
    assert values["id"] == list(range(16))
    assert values["tl_sql"] == [i * 20 for i in range(16)]
    assert values["tl_ext_a"] == [i % 2 for i in range(16)]
    assert values["tl_ext_b"] == [i % 5 for i in range(16)]

    before_move = dataset.version
    dataset.move_column_group("traffic_light", "v1", 2)
    moved = {
        group["name"]: group
        for group in dataset.list_column_groups()
        if group["name"] is not None
    }
    assert moved["traffic_light"]["base_id"] == 2
    historical = dataset.checkout_version(before_move)
    historical_groups = {
        group["name"]: group
        for group in historical.list_column_groups()
        if group["name"] is not None
    }
    assert historical_groups["traffic_light"]["base_id"] == 1
    assert dataset.to_table().to_pydict()["tl_sql"] == [i * 20 for i in range(16)]

    reopened = lance.dataset(uri)
    reopened_groups = {
        group["name"]: group
        for group in reopened.list_column_groups()
        if group["name"] is not None
    }
    assert reopened_groups["traffic_light"]["base_id"] == 2
    assert reopened.to_table() == dataset.to_table()


def test_write_dataset_overwrite_regroup_column_groups(tmp_path):
    _require_unstable_column_groups()
    initial = pa.table({f"c{i}": list(range(8)) for i in range(4)})
    replacement = pa.table({f"c{i}": list(range(8, 16)) for i in range(4)})
    versions = {}
    results = {}
    for regroup in (False, True):
        uri = str(tmp_path / f"regroup-{regroup}.lance")
        created = lance.write_dataset(
            initial, uri, column_groups=2, max_rows_per_file=4
        )
        versions[regroup] = created.version
        results[regroup] = lance.write_dataset(
            replacement,
            uri,
            mode="overwrite",
            max_rows_per_file=4,
            regroup_column_groups=regroup,
        )

    without = results[False]
    assert without.version == versions[False] + 1
    assert without.list_column_groups() == []
    assert all(len(fragment.data_files()) == 1 for fragment in without.get_fragments())
    assert without.to_table().to_pydict() == replacement.to_pydict()

    regrouped = results[True]
    assert regrouped.version == versions[True] + 2
    assert [group["field_names"] for group in regrouped.list_column_groups()] == [
        ["c0", "c1"],
        ["c2", "c3"],
    ]
    assert all(
        len(fragment.data_files()) == 2 for fragment in regrouped.get_fragments()
    )
    assert regrouped.to_table().to_pydict() == replacement.to_pydict()


@pytest.mark.parametrize(
    ("value", "error"),
    [
        (0, ValueError),
        (-1, ValueError),
        ("bogus", ValueError),
        ("fixed:0", ValueError),
        (True, TypeError),
        (1.5, TypeError),
    ],
)
def test_write_dataset_rejects_invalid_column_groups(tmp_path, value, error):
    table = pa.table({"a": range(4)})
    with pytest.raises(error, match="column_groups"):
        lance.write_dataset(table, tmp_path / "invalid.lance", column_groups=value)


def test_add_columns_with_group_specs_sql_and_bases(tmp_path):
    _require_unstable_column_groups()
    base1 = tmp_path / "base1"
    base2 = tmp_path / "base2"
    base1.mkdir()
    base2.mkdir()
    uri = str(tmp_path / "multi_group.lance")
    dataset = lance.write_dataset(
        pa.table({"id": list(range(8)), "a": list(range(8)), "b": list(range(8))}),
        uri,
        column_groups=2,
        initial_bases=[
            DatasetBasePath(str(base1), name="base1", id=1),
            DatasetBasePath(str(base2), name="base2", id=2),
        ],
    )
    dataset.add_columns_with_group_specs(
        {
            "a1": "a + 1",
            "a2": "a + 2",
            "b1": "b + 1",
            "b2": "b + 2",
            "rest": "id + 100",
        },
        [
            ColumnGroupSpec(
                name="group_a",
                version="v1",
                columns=["a1", "a2"],
                mode="new_generation",
                base_id=1,
            ),
            {
                "name": "group_b",
                "version": "v1",
                "columns": ["b1", "b2"],
                "mode": "new_generation",
                "base_id": 2,
            },
            ColumnGroupSpec(
                name="group_rest",
                version="v1",
                columns=["rest"],
                mode="new_generation",
            ),
        ],
    )
    named = {
        group["name"]: group
        for group in dataset.list_column_groups()
        if group["name"] is not None
    }
    assert set(named) == {"group_a", "group_b", "group_rest"}
    assert named["group_a"]["base_id"] == 1
    assert set(named["group_a"]["field_names"]) == {"a1", "a2"}
    assert named["group_b"]["base_id"] == 2
    assert set(named["group_b"]["field_names"]) == {"b1", "b2"}
    assert named["group_rest"]["base_id"] is None
    assert named["group_rest"]["field_names"] == ["rest"]
    assert dataset.schema.names[-5:] == ["a1", "a2", "b1", "b2", "rest"]
    values = dataset.to_table().to_pydict()
    assert values["a1"] == [i + 1 for i in range(8)]
    assert values["a2"] == [i + 2 for i in range(8)]
    assert values["b1"] == [i + 1 for i in range(8)]
    assert values["b2"] == [i + 2 for i in range(8)]
    assert values["rest"] == [i + 100 for i in range(8)]


def test_add_columns_with_group_specs_rejects_invalid_specs(tmp_path):
    _require_unstable_column_groups()
    dataset = lance.write_dataset(
        pa.table({"id": list(range(8))}),
        tmp_path / "invalid_specs.lance",
        column_groups=1,
    )
    version = dataset.version
    invalid_specs = [
        ([], ValueError, "must not be empty"),
        ([{"name": "g", "version": "v1"}], ValueError, "columns"),
        (
            [{"name": "g", "version": "v1", "columns": "id"}],
            TypeError,
            "sequence",
        ),
        (
            [{"name": "g", "version": "v1", "columns": ["id"], "bogus": 1}],
            ValueError,
            "unknown",
        ),
        (
            [
                {
                    "name": "g",
                    "version": "v1",
                    "columns": ["id"],
                    "base_id": True,
                }
            ],
            TypeError,
            "base_id",
        ),
        (
            ColumnGroupSpec(name="g", version="v1", columns=["id"]),
            TypeError,
            "sequence",
        ),
    ]
    for specs, error, match in invalid_specs:
        with pytest.raises(error, match=match):
            dataset.add_columns_with_group_specs({"new_col": "id + 1"}, specs)
    with pytest.raises(ValueError, match="more than one column group"):
        dataset.add_columns_with_group_specs(
            {"x": "id + 1", "y": "id + 2"},
            [
                ColumnGroupSpec(name="g1", version="v1", columns=["x"]),
                ColumnGroupSpec(name="g2", version="v1", columns=["x"]),
            ],
        )
    with pytest.raises(ValueError, match="not assigned"):
        dataset.add_columns_with_group_specs(
            {"x": "id + 1", "y": "id + 2"},
            [ColumnGroupSpec(name="g1", version="v1", columns=["x"])],
        )
    assert dataset.version == version


def test_grouped_add_columns_reads_merge_delta_transaction(tmp_path):
    _require_unstable_column_groups()
    uri = str(tmp_path / "merge_delta_txn.lance")
    table = pa.table({"id": list(range(8)), "time": list(range(8))})
    dataset = lance.write_dataset(table, uri, column_groups=2)
    dataset.add_columns_with_groups(
        {"label": "id * 2"}, "labels", "v1", mode="new_generation"
    )

    transaction = dataset.read_transaction(dataset.version)
    assert transaction is not None
    operation = transaction.operation
    assert isinstance(operation, lance.LanceOperation.MergeDelta)
    assert operation.preserves_nullability is False
    assert operation.schema.to_pyarrow().names == ["id", "time", "label"]
    # MergeDelta carries only the files this commit added to existing fragments.
    assert len(operation.fragments) == len(dataset.get_fragments())
    assert all(len(fragment.files) == 1 for fragment in operation.fragments)

    transactions = dataset.get_transactions(recent_transactions=2)
    assert any(
        isinstance(txn.operation, lance.LanceOperation.MergeDelta)
        for txn in transactions
        if txn is not None
    )


def test_grouped_add_columns_cleans_batch_udf_checkpoint(tmp_path):
    _require_unstable_column_groups()
    uri = str(tmp_path / "grouped_udf.lance")
    table = pa.table({"id": list(range(8)), "time": list(range(8))})
    dataset = lance.write_dataset(table, uri, column_groups=2)
    checkpoint = tmp_path / "cache.sqlite"

    @lance.batch_udf(
        output_schema=pa.schema([pa.field("label", pa.int64())]),
        checkpoint_file=checkpoint,
    )
    def label(batch):
        return pa.record_batch([pc.multiply(batch["id"], 2)], ["label"])

    dataset.add_columns_with_groups(
        label,
        "labels",
        "v1",
        mode="new_generation",
        read_columns=["id"],
    )
    assert dataset.schema.names == ["id", "time", "label"]
    assert "cache.sqlite" not in os.listdir(tmp_path)


def test_grouped_operations_raise_value_error_for_invalid_input(tmp_path):
    _require_unstable_column_groups()
    uri = str(tmp_path / "group_errors.lance")
    base1 = tmp_path / "base1"
    base1.mkdir()
    table = pa.table({"id": list(range(8)), "time": list(range(8))})
    dataset = lance.write_dataset(
        table,
        uri,
        column_groups=2,
        initial_bases=[DatasetBasePath(str(base1), name="base1", id=1)],
    )
    with pytest.raises(ValueError, match="does not exist"):
        dataset.add_columns_with_groups(
            {"x": "id + 1"}, "missing", "v1", mode="append"
        )
    with pytest.raises(ValueError, match="does not exist"):
        dataset.drop_column_group("missing", "v1")
    with pytest.raises(ValueError, match="does not exist"):
        dataset.name_column_group(9999, "renamed", "v1")
    with pytest.raises(ValueError, match="does not exist"):
        dataset.move_column_group("missing", "v1", 1)


def test_grouped_cleanup_reports_column_manifests_removed(tmp_path):
    _require_unstable_column_groups()
    uri = str(tmp_path / "grouped_cleanup.lance")
    table = pa.table({"id": list(range(8)), "time": list(range(8))})
    dataset = lance.write_dataset(table, uri, column_groups=2)
    groups = dataset.list_column_groups()
    assert groups
    live_manifest = Path(uri) / groups[0]["manifest_path"]
    orphan = Path(uri) / "_column_manifests" / "zz" / "orphan.manifest"
    orphan.parent.mkdir(parents=True, exist_ok=True)
    orphan.write_bytes(live_manifest.read_bytes())

    stats = dataset.cleanup_old_versions(delete_unverified=True)
    assert stats.column_manifests_removed >= 1
    assert not orphan.exists()
    # Live group manifests and data must survive the sweep.
    assert dataset.to_table() == table
    assert live_manifest.exists()


def test_create_scalar_index_with_base_id(tmp_path):
    _require_unstable_column_groups()
    base1 = tmp_path / "base1"
    base2 = tmp_path / "base2"
    base1.mkdir()
    base2.mkdir()
    uri = str(tmp_path / "base_index.lance")
    dataset = lance.write_dataset(
        pa.table({"id": list(range(8)), "time": list(range(8))}),
        uri,
        column_groups=2,
        initial_bases=[
            DatasetBasePath(str(base1), name="base1", id=1),
            DatasetBasePath(str(base2), name="base2", id=2),
        ],
    )
    dataset.add_columns_with_groups(
        {"label": "id * 2"},
        "labels",
        "v1",
        mode="new_generation",
        base_id=1,
    )
    dataset.create_scalar_index("label", "BTREE", name="label_idx", base_id=1)
    descriptions = {desc.name: desc for desc in dataset.describe_indices()}
    assert descriptions["label_idx"].segments[0].base_id == 1

    reopened = lance.dataset(uri)
    assert reopened.describe_indices()[0].segments[0].base_id == 1
    filtered = reopened.scanner(filter="label = 4").to_table()
    assert filtered.num_rows == 1
    assert filtered.to_pydict()["id"] == [2]

    with pytest.raises(ValueError, match="does not match column group"):
        reopened.create_scalar_index("label", "BTREE", name="wrong_base", base_id=2)
    assert [desc.name for desc in reopened.describe_indices()] == ["label_idx"]


def test_create_vector_index_with_base_id(tmp_path):
    base1 = tmp_path / "base1"
    base1.mkdir()
    uri = str(tmp_path / "vector_base.lance")
    table = pa.table(
        {
            "id": list(range(32)),
            "vec": pa.array(
                [[float(i), float(i + 1)] for i in range(32)],
                type=pa.list_(pa.float32(), 2),
            ),
        }
    )
    dataset = lance.write_dataset(
        table,
        uri,
        initial_bases=[DatasetBasePath(str(base1), name="base1", id=1)],
    )
    dataset.create_index("vec", "IVF_FLAT", num_partitions=1, base_id=1)
    descriptions = {desc.name: desc for desc in dataset.describe_indices()}
    assert descriptions["vec_idx"].segments[0].base_id == 1
    result = dataset.scanner(
        nearest={"column": "vec", "q": [0.0, 1.0], "k": 1}
    ).to_table()
    assert result.num_rows == 1
    assert result.to_pydict()["id"] == [0]


def test_regroup_column_groups_on_plain_table(tmp_path):
    _require_unstable_column_groups()
    uri = str(tmp_path / "regroup_plain.lance")
    table = pa.table({f"c{i}": list(range(8)) for i in range(4)})
    dataset = lance.write_dataset(table, uri, max_rows_per_file=4)
    assert dataset.list_column_groups() == []
    dataset.update_config({"lance.column_groups.pack_size": "2"})
    metrics = dataset.regroup_column_groups()
    assert metrics is not None
    assert metrics["fragments"] == 2
    assert metrics["files_added"] == 4
    assert metrics["files_removed"] == 2
    assert len(dataset.list_column_groups()) == 2
    assert all(len(fragment.data_files()) == 2 for fragment in dataset.get_fragments())
    assert dataset.to_table() == table
    assert dataset.regroup_column_groups() is None


MB_E15_BUCKET_A = [
    "label_062",
    "label_047",
    "label_055",
    "label_069",
    "label_006",
    "label_083",
    "label_091",
    "label_033",
    "label_021",
    "label_000",
]
MB_E15_BUCKET_B = [
    "label_054",
    "label_024",
    "label_067",
    "label_096",
    "label_053",
    "label_025",
    "label_034",
    "label_066",
    "label_020",
    "label_068",
]
_MB_E15_ASSIGNED = set(MB_E15_BUCKET_A + MB_E15_BUCKET_B)
MB_E15_ROOT = [
    f"label_{index:03d}"
    for index in range(100)
    if f"label_{index:03d}" not in _MB_E15_ASSIGNED
]


def test_mb_e15_python_etl_100_labels(tmp_path):
    _require_unstable_column_groups()
    rows = 16
    labels = [f"label_{index:03d}" for index in range(100)]
    source_data = {
        "id": list(range(rows)),
        "asset_time": [1_700_000_000 + i for i in range(rows)],
    }
    for label_index, label in enumerate(labels):
        source_data[label] = [
            (label_index * 37 + row * 3) % 10_000 for row in range(rows)
        ]
    source_table = pa.table(source_data)
    base1 = tmp_path / "base1"
    base2 = tmp_path / "base2"
    base1.mkdir()
    base2.mkdir()
    source_uri = str(tmp_path / "mb_e15_source.lance")
    target_uri = str(tmp_path / "mb_e15_target.lance")
    source = lance.write_dataset(source_table, source_uri, max_rows_per_file=8)
    source_version = source.version

    target = lance.write_dataset(
        source.to_table(columns=["id", "asset_time"]),
        target_uri,
        max_rows_per_file=8,
        column_groups=2,
        initial_bases=[
            DatasetBasePath(str(base1), name="base1", id=1),
            DatasetBasePath(str(base2), name="base2", id=2),
        ],
    )
    target_base_version = target.version
    target.add_columns_with_group_specs(
        source.to_table(columns=labels),
        [
            ColumnGroupSpec(
                name="etl_bucket_a",
                version="v1",
                columns=MB_E15_BUCKET_A,
                mode="new_generation",
                base_id=1,
            ),
            ColumnGroupSpec(
                name="etl_bucket_b",
                version="v1",
                columns=MB_E15_BUCKET_B,
                mode="new_generation",
                base_id=2,
            ),
            ColumnGroupSpec(
                name="etl_unmigrated",
                version="v1",
                columns=MB_E15_ROOT,
                mode="new_generation",
            ),
        ],
    )
    target_labels_version = target.version
    target.create_scalar_index(MB_E15_BUCKET_A[0], "BTREE", name="etl_a_idx", base_id=1)
    target.create_scalar_index(MB_E15_BUCKET_B[0], "BTREE", name="etl_b_idx", base_id=2)

    reopened = lance.dataset(target_uri)
    named = {
        group["name"]: group
        for group in reopened.list_column_groups()
        if group["name"] is not None
    }
    assert set(named) == {"etl_bucket_a", "etl_bucket_b", "etl_unmigrated"}
    assert named["etl_bucket_a"]["base_id"] == 1
    assert set(named["etl_bucket_a"]["field_names"]) == set(MB_E15_BUCKET_A)
    assert named["etl_bucket_b"]["base_id"] == 2
    assert set(named["etl_bucket_b"]["field_names"]) == set(MB_E15_BUCKET_B)
    assert named["etl_unmigrated"]["base_id"] is None
    assert set(named["etl_unmigrated"]["field_names"]) == set(MB_E15_ROOT)

    target_schema = reopened.schema
    assert target_schema.names == source_table.schema.names
    for actual, expected in zip(target_schema, source_table.schema):
        assert actual.name == expected.name
        assert actual.type == expected.type
        assert actual.nullable == expected.nullable
    assert reopened.to_table().to_pydict() == source_table.to_pydict()

    source_after = lance.dataset(source_uri)
    assert source_after.version == source_version
    assert source_after.to_table().to_pydict() == source_table.to_pydict()

    descriptions = {desc.name: desc for desc in reopened.describe_indices()}
    assert descriptions["etl_a_idx"].segments[0].base_id == 1
    assert descriptions["etl_b_idx"].segments[0].base_id == 2
    first_a_value = source_table.column(MB_E15_BUCKET_A[0])[0].as_py()
    filtered = reopened.scanner(
        filter=f"{MB_E15_BUCKET_A[0]} = {first_a_value}"
    ).to_table()
    assert filtered.num_rows > 0

    projected = reopened.to_table(
        columns=[MB_E15_BUCKET_A[0], MB_E15_BUCKET_B[0], MB_E15_ROOT[0]]
    )
    assert (
        projected.to_pydict()
        == source_table.select(
            [MB_E15_BUCKET_A[0], MB_E15_BUCKET_B[0], MB_E15_ROOT[0]]
        ).to_pydict()
    )

    base_old = reopened.checkout_version(target_base_version)
    assert base_old.schema.names == ["id", "asset_time"]
    labels_old = reopened.checkout_version(target_labels_version)
    assert labels_old.describe_indices() == []
    assert labels_old.to_table().num_rows == rows
