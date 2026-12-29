#
#   Copyright 2025 Hopsworks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#

from hopsworks_common import search_results


class TestSearchResults:
    def test_search_result_from_response_json(self):
        json_dict = {
            "featuregroups": [
                {
                    "name": "test_fg",
                    "version": 1,
                    "description": "test description",
                    "parentProjectId": 1,
                    "parentProjectName": "test_project",
                    "highlights": {
                        "description": "<em>Transaction</em> data",
                        "tags": [],
                    },
                },
            ],
            "featureViews": [
                {
                    "name": "test_fv",
                    "version": 1,
                    "description": "test description",
                    "parentProjectId": 1,
                    "parentProjectName": "test_project",
                    "highlights": {
                        "description": "<em>Transaction</em> data",
                        "tags": [],
                    },
                }
            ],
            "trainingdatasets": [
                {
                    "name": "test_td",
                    "version": 1,
                    "description": "test description",
                    "parentProjectId": 1,
                    "parentProjectName": "test_project",
                    "highlights": {
                        "description": "<em>Transaction</em> data",
                        "tags": [],
                    },
                },
            ],
            "features": [
                {
                    "name": "test_feature",
                    "version": 1,
                    "description": "test description",
                    "parentProjectId": 1,
                    "parentProjectName": "test_project",
                    "highlights": {
                        "description": "<em>Transaction</em> data",
                        "tags": [],
                    },
                },
            ],
            "featuregroupsFrom": 0,
            "featuregroupsTotal": 1,
            "featureViewsFrom": 0,
            "featureViewsTotal": 1,
            "trainingdatasetsFrom": 0,
            "trainingdatasetsTotal": 1,
            "featuresFrom": 0,
            "featuresTotal": 1,
        }

        result = search_results.FeaturestoreSearchResult(json_dict)

        assert len(result.feature_groups) == 1
        assert len(result.feature_views) == 1
        assert len(result.training_datasets) == 1
        assert len(result.features) == 1

        assert result.feature_groups[0].name == "test_fg"
        assert result.feature_views[0].name == "test_fv"
        assert result.training_datasets[0].name == "test_td"
        assert result.features[0].name == "test_feature"

        assert result.feature_groups_total == 1
        assert result.feature_views_total == 1
        assert result.training_datasets_total == 1
        assert result.features_total == 1

    def test_search_result_with_empty_response(self):
        json_dict = {
            "featuregroups": [],
            "featureViews": [],
            "trainingdatasets": [],
            "features": [],
            "featuregroupsFrom": 0,
            "featuregroupsTotal": 0,
            "featureViewsFrom": 0,
            "featureViewsTotal": 0,
            "trainingdatasetsFrom": 0,
            "trainingdatasetsTotal": 0,
            "featuresFrom": 0,
            "featuresTotal": 0,
        }

        result = search_results.FeaturestoreSearchResult(json_dict)

        assert len(result.feature_groups) == 0
        assert len(result.feature_views) == 0
        assert len(result.training_datasets) == 0
        assert len(result.features) == 0

    def test_search_result_with_highlights(self):
        json_dict = {
            "featuregroups": [
                {
                    "name": "test_fg",
                    "version": 1,
                    "description": "test description",
                    "parentProjectId": 1,
                    "parentProjectName": "test_project",
                    "highlights": {
                        "name": "<em>test</em>_fg",
                        "description": "<em>Transaction</em> data",
                        "tags": [{"key": "tag1", "value": "value1"}],
                        "keywords": ["<em>keyword1</em>"],
                    },
                },
            ],
            "featureViews": [],
            "trainingdatasets": [],
            "features": [],
            "featuregroupsFrom": 0,
            "featuregroupsTotal": 1,
            "featureViewsFrom": 0,
            "featureViewsTotal": 0,
            "trainingdatasetsFrom": 0,
            "trainingdatasetsTotal": 0,
            "featuresFrom": 0,
            "featuresTotal": 0,
        }

        result = search_results.FeaturestoreSearchResult(json_dict)

        assert len(result.feature_groups) == 1
        fg = result.feature_groups[0]
        assert fg.highlights.name == "<em>test</em>_fg"
        assert fg.highlights.description == "<em>Transaction</em> data"
        assert fg.highlights.tags == [{"key": "tag1", "value": "value1"}]
        assert fg.highlights.keywords == ["<em>keyword1</em>"]
        assert fg.highlights.has_highlights()

    def test_search_result_project_info(self):
        json_dict = {
            "featuregroups": [
                {
                    "name": "test_fg",
                    "version": 1,
                    "parentProjectId": 123,
                    "parentProjectName": "my_project",
                    "highlights": {},
                },
            ],
            "featureViews": [],
            "trainingdatasets": [],
            "features": [],
            "featuregroupsFrom": 0,
            "featuregroupsTotal": 1,
            "featureViewsFrom": 0,
            "featureViewsTotal": 0,
            "trainingdatasetsFrom": 0,
            "trainingdatasetsTotal": 0,
            "featuresFrom": 0,
            "featuresTotal": 0,
        }

        result = search_results.FeaturestoreSearchResult(json_dict)

        fg = result.feature_groups[0]
        assert fg.project.id == 123
        assert fg.project.name == "my_project"

    def test_search_result_parses_jobs_apps_models_deployments_and_agents(self):
        json_dict = {
            "models": [
                {
                    "name": "all_MiniLM_L6_v2",
                    "version": 1,
                    "framework": "PYTHON",
                    "parentProjectId": 1,
                    "parentProjectName": "test_project",
                }
            ],
            "modelsTotal": 3,
            "modelsFrom": 2,
            "jobs": [{"name": "nightly", "jobType": "PYSPARK", "parentProjectId": 1}],
            "apps": [{"name": "dash", "jobType": "PYTHON_APP", "parentProjectId": 1}],
            "deployments": [{"name": "fraud", "servingTool": "KSERVE"}],
            "agents": [{"name": "bot", "servingTool": "KSERVE"}],
        }

        result = search_results.FeaturestoreSearchResult(json_dict)

        assert [m.name for m in result.models] == ["all_MiniLM_L6_v2"]
        assert result.models[0].version == 1
        assert result.models[0].project.name == "test_project"
        assert result.models[0].raw_data["framework"] == "PYTHON"
        assert result.models_total == 3
        assert result.models_offset == 2
        assert [j.name for j in result.jobs] == ["nightly"]
        assert [a.name for a in result.apps] == ["dash"]
        assert [d.name for d in result.deployments] == ["fraud"]
        assert [a.name for a in result.agents] == ["bot"]
        assert result.jobs_total == 0
        assert result.feature_groups == []

        as_json = result.json()
        assert [m["name"] for m in as_json["models"]] == ["all_MiniLM_L6_v2"]
        assert as_json["modelsTotal"] == 3
        assert as_json["agents"][0]["name"] == "bot"

    def test_search_result_parses_datasets_and_metrics(self):
        json_dict = {
            "datasets": [
                {
                    "hopsworksId": "dataset9",
                    "name": "Resources",
                    "description": "Raw uploads",
                    "datasetId": 7,
                    "datasetIId": 123,
                    "parentProjectId": 1,
                    "parentProjectName": "test_project",
                    "highlights": {"name": "<em>Resources</em>"},
                }
            ],
            "datasetsFrom": 0,
            "datasetsTotal": 1,
            "metrics": [
                {
                    "hopsworksId": "metric42",
                    "name": "revenue",
                    "label": "Revenue",
                    "description": "Gross order value",
                    "tags": [],
                    "semanticProjectId": 4,
                    "semanticProjectName": "sales",
                    "parentProjectId": 1,
                    "parentProjectName": "test_project",
                    "accessProjects": {"1": "test_project"},
                    "highlights": {"description": "Gross <em>order</em> value"},
                }
            ],
            "metricsFrom": 5,
            "metricsTotal": 6,
        }

        result = search_results.FeaturestoreSearchResult(json_dict)

        dataset = result.datasets[0]
        assert dataset.name == "Resources"
        assert dataset.description == "Raw uploads"
        assert dataset.version is None
        assert dataset.project.name == "test_project"
        assert dataset.raw_data["datasetId"] == 7
        assert dataset.highlights.name == "<em>Resources</em>"
        assert result.datasets_offset == 0
        assert result.datasets_total == 1

        metric = result.metrics[0]
        assert isinstance(metric, search_results.MetricSearchResult)
        assert metric.name == "revenue"
        assert metric.label == "Revenue"
        assert metric.description == "Gross order value"
        assert metric.semantic_project_id == 4
        assert metric.semantic_project_name == "sales"
        assert metric.project.id == 1
        assert metric.highlights.description == "Gross <em>order</em> value"
        assert result.metrics_offset == 5
        assert result.metrics_total == 6
        assert result.jobs == []

        as_json = result.json()
        assert as_json["datasets"][0]["name"] == "Resources"
        assert as_json["datasetsTotal"] == 1
        assert as_json["metrics"][0]["label"] == "Revenue"
        assert as_json["metrics"][0]["semantic_project_name"] == "sales"
        assert as_json["metrics"][0]["project"]["name"] == "test_project"
        assert as_json["metricsFrom"] == 5
        assert as_json["metricsTotal"] == 6

    def test_search_result_without_dataset_or_metric_buckets(self):
        result = search_results.FeaturestoreSearchResult({"featuregroups": []})

        assert result.datasets == []
        assert result.metrics == []
        assert result.saved_queries == []
        assert result.datasets_total == 0
        assert result.metrics_total == 0
        assert result.saved_queries_total == 0

    def test_search_result_parses_saved_queries_as_metric_hits(self):
        result = search_results.FeaturestoreSearchResult(
            {
                "savedQueries": [
                    {
                        "hopsworksId": "savedquery3-1",
                        "name": "revenue_by_country",
                        "label": "Revenue by country",
                        "semanticProjectId": 4,
                        "semanticProjectName": "sales",
                        "parentProjectId": 1,
                        "parentProjectName": "test_project",
                    }
                ],
                "savedQueriesFrom": 0,
                "savedQueriesTotal": 1,
            }
        )

        saved_query = result.saved_queries[0]
        assert isinstance(saved_query, search_results.MetricSearchResult)
        assert saved_query.name == "revenue_by_country"
        assert saved_query.label == "Revenue by country"
        assert saved_query.semantic_project_name == "sales"
        assert result.saved_queries_offset == 0
        assert result.saved_queries_total == 1
        as_json = result.json()
        assert as_json["savedQueries"][0]["semantic_project_name"] == "sales"
        assert as_json["savedQueriesTotal"] == 1

    def test_search_result_parses_semantic_projects(self):
        result = search_results.FeaturestoreSearchResult(
            {
                "semanticProjects": [
                    {
                        "hopsworksId": "semproj7",
                        "name": "sales",
                        "rootPath": "/Projects/test_project/Resources/semantic/sales",
                        "format": "DBT",
                        "deploymentMode": "FOLLOW",
                        "semanticProjectId": 7,
                        "tags": [{"key": "domain", "value": "sales"}],
                        "parentProjectId": 1,
                        "parentProjectName": "test_project",
                        "href": "project/1/semantic/projects/7",
                        "highlights": {"name": "<em>sales</em>"},
                    }
                ],
                "semanticProjectsFrom": 0,
                "semanticProjectsTotal": 1,
            }
        )

        sp = result.semantic_projects[0]
        assert isinstance(sp, search_results.SemanticProjectSearchResult)
        assert sp.name == "sales"
        assert sp.root_path == "/Projects/test_project/Resources/semantic/sales"
        assert not hasattr(sp, "format")
        assert sp.deployment_mode == "FOLLOW"
        assert sp.semantic_project_id == 7
        assert sp.href == "project/1/semantic/projects/7"
        assert sp.project.name == "test_project"
        assert sp.raw_data["tags"] == [{"key": "domain", "value": "sales"}]
        assert result.semantic_projects_offset == 0
        assert result.semantic_projects_total == 1

        as_json = result.json()
        assert as_json["semanticProjects"][0]["root_path"] == sp.root_path
        assert as_json["semanticProjects"][0]["semantic_project_id"] == 7
        assert as_json["semanticProjectsTotal"] == 1

    def test_search_result_without_a_semantic_project_bucket(self):
        result = search_results.FeaturestoreSearchResult({})

        assert result.semantic_projects == []
        assert result.semantic_projects_total == 0

    def test_search_result_parses_data_sources(self):
        json_dict = {
            "dataSources": [
                {
                    "name": "sales_s3",
                    "description": "Raw sales exports",
                    "connectorType": "S3",
                    "featurestoreId": 67,
                    "parentProjectId": 1,
                    "parentProjectName": "test_project",
                }
            ],
            "dataSourcesFrom": 10,
            "dataSourcesTotal": 11,
        }

        result = search_results.FeaturestoreSearchResult(json_dict)

        assert [d.name for d in result.data_sources] == ["sales_s3"]
        assert result.data_sources[0].raw_data["connectorType"] == "S3"
        assert result.data_sources[0].project.name == "test_project"
        assert result.data_sources_offset == 10
        assert result.data_sources_total == 11

        as_json = result.json()
        assert [d["name"] for d in as_json["dataSources"]] == ["sales_s3"]
        assert as_json["dataSourcesFrom"] == 10
        assert as_json["dataSourcesTotal"] == 11

    def test_search_without_data_sources_bucket_is_empty(self):
        result = search_results.FeaturestoreSearchResult({})

        assert result.data_sources == []
        assert result.data_sources_total == 0

    def test_search_api_sends_the_data_source_doc_type(self, mocker):
        from hopsworks_common.core.search_api import SearchApi

        client_mock = mocker.Mock()
        client_mock._project_id = 119
        client_mock._send_request.return_value = {"dataSources": [{"name": "s3"}]}
        mocker.patch("hopsworks_common.client._get_instance", return_value=client_mock)

        result = SearchApi()._search(doc_type="DATASOURCE", search_term="s3")

        query_params = client_mock._send_request.call_args.kwargs["query_params"]
        assert query_params["docType"] == "DATASOURCE"
        assert [d.name for d in result.data_sources] == ["s3"]
