"""
Reusable Python functions that pipeline configs can call by dotted path, e.g.

    python_callable = "callables.common.log_message"

Write a function once here, then reuse it from any number of configs with different op_kwargs.
"""
