# The cloud peer for the experiment harness: the same code that runs in
# Lambda, serving plain HTTP against DynamoDB Local. Built from the repo root:
#   docker build -t holdfast-cloud:dev -f cloud/Dockerfile .
FROM golang:1.27.4-trixie@sha256:0265811751813d84b20ece57dc7af6c2f9832595c5e8dc3d138f05aca9f9bf28 AS build
WORKDIR /src
COPY go.mod ./
COPY internal ./internal
COPY cloud/go.mod cloud/go.sum ./cloud/
WORKDIR /src/cloud
RUN go mod download
COPY cloud/*.go ./
RUN CGO_ENABLED=0 go build -tags lambda.norpc -trimpath -ldflags="-s -w" -o /out/cloud .

FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0
# iproute2 for tc netem, so the harness can impair the relay's mesh link
# like any node's; the peer itself runs unprivileged.
# upgrade takes the trixie-security fixes newer than the pinned base; the
# image scan in check.sh fails without them.
RUN apt-get update \
 && apt-get upgrade -y --no-install-recommends \
 && apt-get install -y --no-install-recommends iproute2 ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/cloud /usr/local/bin/cloud
COPY harness/netem.sh /usr/local/bin/netem
RUN chmod 0755 /usr/local/bin/netem
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/cloud"]
