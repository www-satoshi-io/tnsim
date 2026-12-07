# tnsim image: a static binary on an empty base.
#   docker build -t tnsim .
#   docker build --build-arg GO_IMAGE=<any image with Go >= 1.24> --build-arg VERSION=$(git describe --always) -t tnsim .
ARG GO_IMAGE=golang:1.24
FROM ${GO_IMAGE} AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
COPY web ./web
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /tnsim .

FROM scratch
COPY --from=build /tnsim /tnsim
EXPOSE 8090
# Inside a container the simulator listens on all of the container's interfaces; which host address reaches it is
# decided by the port mapping (-p 127.0.0.1:8090:8090). It is an environment setting, not a default argument, so
# that arguments given to `docker run` do not undo it; -listen still overrides it.
ENV TNSIM_LISTEN=0.0.0.0:8090
ENTRYPOINT ["/tnsim"]
