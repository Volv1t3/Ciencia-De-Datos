"""Optional audit metadata, never supplied to the classifier as features."""
from datetime import date
from typing import Literal
from pydantic import BaseModel, ConfigDict, Field, model_validator

class SimulationContext(BaseModel):
    model_config=ConfigDict(extra="forbid")
    simulation_id: str=Field(pattern=r"^[A-Za-z0-9_-]{1,80}$")
    batch_id: int=Field(ge=1,le=30)
    scenario: Literal["clean","drift"]
    ssd_key: str=Field(pattern=r"^[A-Fa-f0-9]{64,128}$")
    observation_date: date
    simulated_at: date

    @model_validator(mode="after")
    def observation_precedes_prediction(self):
        if self.observation_date > self.simulated_at:
            raise ValueError("Observation is in the simulated future")
        return self
