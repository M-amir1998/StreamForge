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
    booleanParam(name: 'RUN_ANALYTICS', defaultValue: false, description: 'ClickHouse projection: not built (the projection runs on PostgreSQL); fails as NOT RUN')
    booleanParam(name: 'RUN_EXTENDED_BENCHMARKS', defaultValue: false, description: 'Longer benchmark sweeps')
    booleanParam(name: 'RUN_RENDER', defaultValue: false, description: 'Check README visual assets against docs/assets/manifest.json (needs python3)')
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
        // Generated protobuf code must match the definitions (buf lint + generate + diff).
        sh 'scripts/test/proto-check.sh'
      }
    }
    stage('Unit tests') {
      steps {
        // The test2json event stream is the machine-readable report (archived
        // below); go test exits non-zero on any failure, failing the stage.
        sh 'mkdir -p results/ci && go test -count=1 -json -coverprofile=results/ci/coverage.out ./... > results/ci/unit.jsonl'
        sh 'go tool cover -func=results/ci/coverage.out | tail -1 | tee results/ci/coverage.txt'
        // Unit tests of the benchmark oracle and checkers (Python standard library only).
        sh 'if command -v python3 >/dev/null; then python3 scripts/bench/oracle_test.py; else echo "SKIPPED: python3 not available"; fi'
        // Relative links and heading anchors in every tracked Markdown file.
        sh 'if command -v python3 >/dev/null; then python3 scripts/test/doc_links.py; else echo "SKIPPED: python3 not available"; fi'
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
        sh 'set +x; go tool -modfile=tools/go.mod gitleaks git . --no-banner --redact --config .gitleaks.toml'
      }
    }
    stage('Build binaries') {
      steps {
        sh 'mkdir -p bin && go build -trimpath -ldflags "-s -w" -o bin/ ./cmd/...'
        sh 'bin/streamforge version'
      }
    }
    stage('Bounded demo') {
      steps {
        // In-process broker, no Docker or network: 5,000 events, then the
        // accounting is checked (no lag, one outcome per record).
        sh 'scripts/test/demo-check.sh bin/streamforge 5000'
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
        // The analytical projection is implemented on PostgreSQL and tested in
        // the integration stage; there is no ClickHouse adapter to test.
        sh 'echo "NOT RUN: no ClickHouse adapter exists; see docs/architecture/analytics.md"; exit 1'
      }
    }
    stage('Container image') {
      when { expression { params.BUILD_IMAGES } }
      steps {
        // Multi-stage build (pinned builder digest) to a scratch image; run it
        // read-only, without capabilities, as its non-root user.
        sh 'docker build -t streamforge:ci-${BUILD_NUMBER} --build-arg REVISION=$(git rev-parse HEAD) .'
        sh 'docker run --rm --read-only --cap-drop ALL --security-opt no-new-privileges streamforge:ci-${BUILD_NUMBER} version -json'
        sh 'test "$(docker inspect -f "{{.Config.User}}" streamforge:ci-${BUILD_NUMBER})" = "65532:65532"'
      }
    }
    stage('Compose deployment smoke') {
      when { expression { params.BUILD_IMAGES && params.RUN_INTEGRATION } }
      steps {
        // core + state + app + observability in an isolated compose project:
        // load through the containerized gateway, accounting, Prometheus
        // targets, then down -v (this project's volumes only).
        sh 'SF_SMOKE_RATE=300 SF_SMOKE_DURATION=20s scripts/dev/compose-smoke.sh'
      }
    }
    stage('Helm') {
      steps {
        // helm lint --strict, template, values-schema refusals and kubeconform,
        // from pinned images (needs Docker); no cluster is touched.
        sh 'if docker info >/dev/null 2>&1; then scripts/dev/helm-check.sh; else echo "SKIPPED: Docker not available for the pinned helm image"; fi'
      }
    }
    stage('Kubernetes smoke') {
      when { expression { params.RUN_K8S_SMOKE } }
      steps {
        // Not implemented in this repository: installing needs an authorized
        // local cluster (kind/k3d). Recorded as not run, never as passed.
        sh 'echo "NOT RUN: Kubernetes install smoke needs an authorized cluster; see docs/deploy/profiles.md"; exit 1'
      }
    }
    stage('Visual assets') {
      when { expression { params.RUN_RENDER } }
      steps {
        // Rendering needs a running stack and a browser, so CI only checks the
        // committed assets: each listed in the manifest, sizes match, <= 3 MiB.
        sh 'python3 scripts/render/assets.py check'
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
      archiveArtifacts artifacts: 'results/ci/*.txt, results/ci/*.jsonl, results/ci/*.json, results/ci/coverage.out', allowEmptyArchive: true, fingerprint: false
      sh 'scripts/test/integration.sh down || true'
      sh 'scripts/dev/compose-smoke.sh down || true'
      cleanWs(deleteDirs: true, notFailBuild: true, patterns: [[pattern: '.cache/**', type: 'EXCLUDE']])
    }
  }
}
