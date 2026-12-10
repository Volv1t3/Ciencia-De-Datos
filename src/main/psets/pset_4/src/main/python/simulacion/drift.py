"""One reproducible covariate shift; original OBT and truth remain untouched."""
DRIFT_FEATURE = "DAYS_SINCE_FIRST_SEEN"
DRIFT_BATCH = 5
DRIFT_OFFSET_DAYS = 365
SCENARIOS = ("clean", "drift")


def age_offset(scenario: str, batch_id: int) -> int:
    if scenario not in SCENARIOS:
        raise ValueError("Unknown scenario")
    return DRIFT_OFFSET_DAYS if scenario == "drift" and batch_id == DRIFT_BATCH else 0


def alter_inputs(inputs: dict, scenario: str, batch_id: int) -> dict:
    offset = age_offset(scenario, batch_id)
    result=dict(inputs)
    if offset:
        age=result[DRIFT_FEATURE]
        if age is None:
            raise ValueError("Observed SSD age must not be missing")
        result[DRIFT_FEATURE]=float(age)+offset
    return result
