"""Connect Airflow's task termination hook to the local workload lifecycle."""

from airflow.providers.standard.operators.python import PythonOperator

from telco_airflow.runner import WorkloadLifecycle


class TelcoPipelineOperator(PythonOperator):
    def execute(self, context):
        lifecycle = WorkloadLifecycle()
        self._lifecycle = lifecycle
        self.op_kwargs["lifecycle"] = lifecycle
        try:
            result = super().execute(context)
            lifecycle.check_cancelled()
            return result
        finally:
            self._lifecycle = None

    def on_kill(self):
        lifecycle = getattr(self, "_lifecycle", None)
        if lifecycle is not None:
            lifecycle.cancel()
