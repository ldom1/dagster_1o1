from pydantic import BaseModel


class TriggerSlurmPipelineRequest(BaseModel):
    input_dir: str
    output_dir: str
    kpi_dir: str
    persistence_dir: str
