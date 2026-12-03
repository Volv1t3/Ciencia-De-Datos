"""PSet 3 holdout boundaries and explicit simulated label-release clock."""
from dataclasses import dataclass
from datetime import date, timedelta

HOLDOUT_START = date(2019, 11, 1)
HOLDOUT_END = date(2019, 11, 30)
HORIZON_DAYS = 30

@dataclass(frozen=True)
class Batch:
    batch_id: int
    start: date
    end: date

    @property
    def available_on(self) -> date:
        # Conservative batch release: even the last observation has completed its horizon.
        return self.end + timedelta(days=HORIZON_DAYS)

    def to_dict(self):
        return {"batch_id":self.batch_id,"start":self.start.isoformat(),"end":self.end.isoformat(),
                "available_on":self.available_on.isoformat()}


def build_batches(count: int = 8, observation_dates=None) -> list[Batch]:
    if observation_dates is not None:
        observed=sorted({date.fromisoformat(d) if isinstance(d,str) else d for d in observation_dates})
        if any(d < HOLDOUT_START or d > HOLDOUT_END for d in observed):
            raise ValueError("Observation outside holdout")
        if not 8 <= count <= len(observed):
            raise ValueError("Need at least eight observed dates for nonempty batches")
        width,remainder=divmod(len(observed),count)
        cursor=HOLDOUT_START;offset=0;result=[]
        for i in range(count):
            offset+=width+(i<remainder)
            end=observed[offset-1] if i<count-1 else HOLDOUT_END
            result.append(Batch(i+1,cursor,end))
            cursor=end+timedelta(days=1)
        return result
    days=(HOLDOUT_END-HOLDOUT_START).days+1
    if not 8 <= count <= days:
        raise ValueError("Need at least 8 nonempty consecutive holdout batches")
    width,remainder=divmod(days,count)
    cursor=HOLDOUT_START
    result=[]
    for i in range(count):
        end=cursor+timedelta(days=width+(i<remainder)-1)
        result.append(Batch(i+1,cursor,end))
        cursor=end+timedelta(days=1)
    return result


def is_mature(batch: Batch, as_of: date) -> bool:
    return as_of >= batch.available_on
