# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Python entry points for persisted column groups and multi-bucket writes."""

import os

import lance
import pyarrow as pa
import pytest
from lance import DatasetBasePath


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
