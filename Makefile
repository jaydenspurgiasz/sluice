# Sluice — plain go tooling, no kubebuilder binary required.

CONTROLLER_GEN_VERSION ?= v0.16.5
ENVTEST_VERSION        ?= release-0.19
ENVTEST_K8S_VERSION    ?= 1.31.0
IMG                    ?= ghcr.io/sluice-dev/sluice:0.1.0

CONTROLLER_GEN = go run sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_GEN_VERSION)

.PHONY: all
all: generate manifests test build

.PHONY: generate
generate: ## deepcopy methods
	$(CONTROLLER_GEN) object:headerFile=hack/boilerplate.go.txt paths="./api/v1alpha1;./api/v1"

.PHONY: manifests
manifests: ## CRDs (both v1alpha1 and v1) + RBAC into config/, mirrored into the Helm chart
	$(CONTROLLER_GEN) crd:allowDangerousTypes=true paths="./api/v1alpha1;./api/v1" \
		output:crd:artifacts:config=config/crd/bases
	$(CONTROLLER_GEN) rbac:roleName=sluice-manager-role paths="./internal/controller" \
		output:rbac:artifacts:config=config/rbac
	@mkdir -p charts/sluice/crds
	@cp config/crd/bases/*.yaml charts/sluice/crds/

.PHONY: fmt
fmt:
	go fmt ./...

.PHONY: vet
vet:
	go vet ./...

.PHONY: test
test: ## unit tests; envtest binaries used when they provision
	go test ./... -count=1

.PHONY: build
build:
	go build -o bin/manager ./cmd/manager

.PHONY: docker
docker:
	docker build -t $(IMG) .

.PHONY: tidy
tidy:
	go mod tidy
