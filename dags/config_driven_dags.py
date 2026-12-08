"""
The ONLY Python DAG file in this project.

Airflow parses this file; it reads every pipeline config under $DAG_FACTORY_CONFIG_DIR
(default /opt/airflow/pipelines) and registers one Airflow DAG per pipeline.

To add or change a pipeline, edit a .conf / .json / .yaml file in pipelines/ - never this file.
The DAG processor re-parses this file every ~30 seconds, so config edits show up on their own.
"""

import os
import sys

_include = os.environ.get(
    "DAG_FACTORY_INCLUDE_DIR",
    os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "include")),
)
if _include not in sys.path:
    sys.path.insert(0, _include)

from dag_factory import generate_dags  # noqa: E402

for _dag_id, _dag in generate_dags().items():
    globals()[_dag_id] = _dag  # module-level names are how Airflow discovers DAGs
