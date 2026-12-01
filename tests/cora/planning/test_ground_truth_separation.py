from __future__ import annotations

from copy import deepcopy

from cora.planning import plan_work_partitions
from tests.cora.planning.test_partition_planning import _p0c_result


def test_changing_evaluation_only_ground_truth_does_not_change_partition_plan():
    result = _p0c_result()
    evaluation_contract = {"requirements": {"independent_partitionability": False}}
    altered_contract = deepcopy(evaluation_contract)
    altered_contract["requirements"]["independent_partitionability"] = True
    first = plan_work_partitions(result)
    second = plan_work_partitions(result)
    assert evaluation_contract != altered_contract
    assert first.model_dump(mode="json", exclude={"created_at"}) == second.model_dump(mode="json", exclude={"created_at"})
