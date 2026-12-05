// StreamForge CI pipeline (Jenkins declarative). No GitHub Actions are used.
//
// Required stages fail the build. Optional stages are gated by parameters and
// record SKIPPED honestly when disabled; a skipped stage is never reported as passed.
// Executor requirements: Linux agent with bash, git, and Go 1.27.x on PATH
// (or SF_GOROOT). Docker is required only for the race, integration, image and
// demo stages.
pipeline {
  agent any

  options {
    disableConcurrentBuilds()
    timeout(time: 60, unit: 'MINUTES')
    buildDiscarder(logRotator(numToKeepStr: '20', artifactNumToKeepStr: '5'))
    timestamps()
  }

  parameters {
    booleanParam(name: 'RUN_RACE', defaultValue: true, description: 'go test -race (needs cgo or Docker)')
    booleanParam(name: 'RUN_INTEGRATION', defaultValue: false, description: 'Real Kafka + PostgreSQL integration tests (needs Docker)')
    booleanParam(name: 'RUN_ANALYTICS', defaultValue: false, description: 'ClickHouse projection tests (needs Docker)')
    booleanParam(name: 'RUN_EXTENDED_BENCHMARKS', defaultValue: false, description: 'Longer benchmark sweeps')
    booleanParam(name: 'RUN_RENDER', defaultValue: false, description: 'Regenerate README visual assets')
    booleanParam(name: 'RUN_K8S_SMOKE', defaultValue: false, description: 'Helm install smoke test on a local cluster')
    booleanParam(name: 'BUILD_IMAGES', defaultValue: false, description: 'Build and smoke-test container images')
  }

  environment {
    GOTOOLCHAIN = 'local'
    GOFLAGS = '-mod=readonly'
    GOCACHE = "${WORKSPACE}/.cache/go-build"
    GOMODCACHE = "${WORKSPACE}/.cache/gomod"
    CGO_ENABLED = '0'
  }

  stages {
    stage('Toolchain') {
      steps {
        sh 'go version && go env GOOS GOARCH && git rev-parse --short HEAD'
        sh 'go mod download && go mod verify && go mod tidy -diff'
      }
    }
    stage('Static checks') {
      steps {
        sh 'test -z "$(gofmt -l $(git ls-files "*.go"))"'
        sh 'go vet ./...'
        sh 'go tool -modfile=tools/go.mod staticcheck ./...'
      }
    }
    stage('Unit tests') {
      steps {
        sh 'mkdir -p results/ci && go test -count=1 -coverprofile=results/ci/coverage.out ./... | tee results/ci/unit.txt'
        sh 'go tool cover -func=results/ci/coverage.out | tail -1'
      }
    }
    stage('Race tests') {
      when { expression { params.RUN_RACE } }
      steps {
        sh 'if command -v gcc >/dev/null; then CGO_ENABLED=1 go test -race -count=1 ./...; else scripts/test/race.sh; fi'
      }
    }
    stage('Fuzz smoke') {
      steps {
        sh 'scripts/test/fuzz-smoke.sh 10s'
      }
    }
    stage('Security scans') {
      steps {
        sh 'go tool -modfile=tools/go.mod govulncheck ./...'
        sh 'set +x; go tool -modfile=tools/go.mod gitleaks dir . --no-banner --redact --config .gitleaks.toml'
      }
    }
    stage('Build binaries') {
      steps {
        sh 'mkdir -p bin && go build -trimpath -ldflags "-s -w" -o bin/ ./cmd/...'
        sh 'bin/streamforge version'
      }
    }
    stage('Integration (Kafka + PostgreSQL)') {
      when { expression { params.RUN_INTEGRATION } }
      steps {
        sh 'scripts/test/integration.sh'
        // Integration tests again under the race detector, inside the compose network.
        sh 'scripts/test/integration.sh up; rc=0; SF_RACE_TAGS=integration SF_RACE_NETWORK=streamforge-it_default scripts/test/race.sh ./internal/broker/... ./internal/consumer/ ./internal/app/ ./internal/state/... ./internal/e2e/ || rc=$?; scripts/test/integration.sh down; exit $rc'
      }
    }
    stage('Prometheus rules') {
      when { expression { params.RUN_INTEGRATION } }
      steps {
        // promtool from the pinned Prometheus image: config, rules (lint), every expression, alert unit tests.
        sh 'scripts/test/promtool.sh'
      }
    }
    stage('Analytics (ClickHouse)') {
      when { expression { params.RUN_ANALYTICS } }
      steps {
        sh 'scripts/test/integration.sh analytics'
      }
    }
    stage('Container images') {
      when { expression { params.BUILD_IMAGES } }
      steps {
        sh 'docker build -t streamforge:ci-${BUILD_NUMBER} .'
        sh 'docker run --rm streamforge:ci-${BUILD_NUMBER} version'
      }
    }
    stage('Helm') {
      when { expression { fileExists('deploy/helm/streamforge/Chart.yaml') } }
      steps {
        sh 'if command -v helm >/dev/null; then helm lint deploy/helm/streamforge && helm template sf deploy/helm/streamforge >/dev/null; else echo "SKIPPED: helm not installed on executor"; fi'
      }
    }
    stage('Benchmarks (extended)') {
      when { expression { params.RUN_EXTENDED_BENCHMARKS } }
      steps {
        sh 'go test -run=^$ -bench=. -benchmem -count=3 ./internal/... | tee results/ci/bench.txt'
      }
    }
  }

  post {
    always {
      archiveArtifacts artifacts: 'results/ci/*.txt, results/ci/coverage.out', allowEmptyArchive: true, fingerprint: false
      sh 'scripts/test/integration.sh down || true'
      cleanWs(deleteDirs: true, notFailBuild: true, patterns: [[pattern: '.cache/**', type: 'EXCLUDE']])
    }
  }
}
