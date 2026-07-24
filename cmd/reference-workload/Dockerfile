FROM golang:1.26 AS build
WORKDIR /workspace
COPY go.mod go.sum ./
RUN go mod download
COPY internal/ internal/
COPY cmd/reference-workload/ cmd/reference-workload/
RUN CGO_ENABLED=0 GOOS=linux go build -a -o reference-workload ./cmd/reference-workload

FROM gcr.io/distroless/static:nonroot
WORKDIR /
COPY --from=build /workspace/reference-workload .
USER 65532:65532
ENTRYPOINT ["/reference-workload"]
