// hopsworks to PyPI from a release branch: the sdist, the pure-Python wheel and the Linux x86_64 wheel that
// bundles hopsworks_native. rust/packaging/build.sh builds all of them and imports hopsworks_native from the
// native wheel before anything is uploaded. publish.sh keeps them under the commit on repo.hops.works first,
// and PyPI gets the kept files, so that a retry of a commit uploads the same bytes (pypi_publish.sh).
pipeline {
    agent { label "local" }

    options {
        disableConcurrentBuilds()
    }

    stages {
        stage("build") {
            steps {
                sh "rm -rf dist && CACHE_SCOPE=release rust/packaging/build.sh dist"
                sh '''
                    set -eu
                    commit=$(git rev-parse HEAD)
                    bash rust/packaging/publish.sh dist "$commit" > /dev/null
                    rm -rf release
                    cp -r "/opt/repository/master/hopsworks/$commit" release
                '''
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
                sh 'rust/packaging/pypi_publish.sh release'
            }
        }
    }
}
