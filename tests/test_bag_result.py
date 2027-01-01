# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

import pytest

from ivmark.workload.validation import parse_bag_result


@pytest.mark.parametrize("counts", [(0, 0, 0), (1, 3, 0), (2, 1, 1), (4, 3, 2)])
def test_consistent_bag_result(counts):
    assert parse_bag_result([counts]) == counts


@pytest.mark.parametrize("rows", [None, [], [[0, 0, 0], [0, 0, 0]], [[0]], [[0, 0, 0, 0]],
                                  [[False, 0, 0]], [[0.0, 0, 0]], [["0", 0, 0]], [[None, 0, 0]],
                                  [[0, 1, 0]], [[2, 0, 0]], [[3, 1, 0]], [[-1, 0, 0]]])
def test_malformed_or_inconsistent_bag_result_is_rejected(rows):
    with pytest.raises(ValueError):
        parse_bag_result(rows)


def test_nonfinite_sentinel_is_not_equality():
    with pytest.raises(NotImplementedError, match="NON_FINITE_FLOAT"):
        parse_bag_result([[-1, -1, -1]])


def test_reader_stops_after_two_rows():
    seen = []

    def rows():
        for index in range(100):
            seen.append(index)
            yield [0, 0, 0]

    with pytest.raises(ValueError):
        parse_bag_result(rows())
    assert seen == [0, 1]
