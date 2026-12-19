from common.hopsworks_client import HopsworksClient
from common.transformations import create_transformation_feature_views


if __name__ == "__main__":
    hopsworks_client = HopsworksClient()
    create_transformation_feature_views(hopsworks_client)
    hopsworks_client.close()
