"""Online feature vectors with transformation functions, one user class per feature view.

Run one class at a time to compare them: users of one process share its core.
"""

import random

import nest_asyncio
from common.hopsworks_client import HopsworksClient
from common.stop_watch import measure
from common.transformation_functions import CHAIN_LENGTHS
from common.transformations import get_transformation_fv
from locust import User, constant, events, task


@events.init.add_listener
def on_locust_init(environment, **kwargs):
    environment.hopsworks_client = HopsworksClient(environment)


class TransformationUser(User):
    abstract = True
    wait_time = constant(0)
    feature_view = None
    request_parameters = None

    def on_start(self):
        self.hopsworks_client = self.environment.hopsworks_client
        self.fv = get_transformation_fv(self.hopsworks_client, self.feature_view)
        self.timeout = self.hopsworks_client.hopsworks_config.get("timeout", 10)
        nest_asyncio.apply()
        # The first calls open connections and compile the functions.
        self.fv.get_feature_vector(
            {"ip": 0}, request_parameters=self.request_parameters, timeout=self.timeout
        )
        self.fv.get_feature_vectors(
            [{"ip": 0}],
            request_parameters=self.request_parameters,
            timeout=self.timeout,
        )

    def _keys(self, count):
        # Distinct, since a key that a batch repeats is looked up once.
        return [
            {"ip": ip} for ip in random.sample(range(self.hopsworks_client.rows), count)
        ]

    @task
    def get_feature_vector(self):
        [key] = self._keys(1)
        with measure("GET", self.feature_view):
            vector = self.fv.get_feature_vector(
                key, request_parameters=self.request_parameters, timeout=self.timeout
            )
            if not vector:
                raise LookupError(f"No feature vector for {key}")

    @task
    def get_feature_vectors(self):
        keys = self._keys(self.hopsworks_client.batch_size)
        with measure(f"GET {len(keys)}", self.feature_view):
            vectors = self.fv.get_feature_vectors(
                keys, request_parameters=self.request_parameters, timeout=self.timeout
            )
            if len(vectors) != len(keys):
                raise LookupError(
                    f"{len(vectors)} feature vectors for {len(keys)} keys"
                )


class Untransformed(TransformationUser):
    feature_view = "untransformed"


class CustomPython(TransformationUser):
    feature_view = "custom_python"
    request_parameters = {"budget": 500.0}


class CustomPandas(TransformationUser):
    feature_view = "custom_pandas"
    request_parameters = {"budget": 500.0}


class CustomArrow(TransformationUser):
    feature_view = "custom_arrow"
    request_parameters = {"budget": 500.0}


class BuiltinScaling(TransformationUser):
    feature_view = "builtin_scaling"


class BuiltinEncoding(TransformationUser):
    feature_view = "builtin_encoding"


class BuiltinBinning(TransformationUser):
    feature_view = "builtin_binning"


class BuiltinImputation(TransformationUser):
    feature_view = "builtin_imputation"


# Chain1Python to Chain5Arrow: a chain of 1, 3 or 5 steps in each mode.
for _length in CHAIN_LENGTHS:
    for _mode in ("python", "pandas", "arrow"):
        _name = f"Chain{_length}{_mode.capitalize()}"
        globals()[_name] = type(
            _name, (TransformationUser,), {"feature_view": f"chain{_length}_{_mode}"}
        )
