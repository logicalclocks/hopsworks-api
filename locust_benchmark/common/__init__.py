# Importing locust patches the standard library for gevent, which has to happen before hopsworks imports ssl.
import locust  # noqa: F401
