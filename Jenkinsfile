// hopsworks to PyPI from a release branch: the sdist, the pure-Python wheel and the Linux x86_64 wheel that
// bundles hopsworks-native. rust/packaging/build.sh builds all of them and imports hopsworks_common._native from the
// native wheel before anything is uploaded.
pipeline {
    agent { label "local" }

    options {
        disableConcurrentBuilds()
    }

    stages {
        stage("build") {
            steps {
                sh "rm -rf dist && CACHE_SCOPE=release rust/packaging/build.sh dist"
            }
        }
        stage("publish") {
            agent {
                docker {
                    label "local"
                    image "docker.hops.works/hopsworks_twine/hopsworks_twine:0.0.1"
                    reuseNode true
                }
            }
            environment {
                PYPI = credentials('977daeb0-e1c8-43a0-b35a-fc37bb9eee9b')
            }
            steps {
                sh 'twine upload -u "$PYPI_USR" -p "$PYPI_PSW" --skip-existing dist/hopsworks-*'
            }
        }
    }
}
