FROM golang:1.26 AS build
WORKDIR /workspace
COPY go.mod go.sum ./
RUN go mod download
COPY internal/ internal/
COPY cmd/mock-provider/ cmd/mock-provider/
RUN CGO_ENABLED=0 GOOS=linux go build -a -o mock-provider ./cmd/mock-provider

FROM gcr.io/distroless/static:nonroot
WORKDIR /
COPY --from=build /workspace/mock-provider .
USER 65532:65532
ENTRYPOINT ["/mock-provider"]
