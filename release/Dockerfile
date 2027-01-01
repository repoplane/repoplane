# The release images, built from the static (musl) binaries the release workflow already built:
# no Rust here. The build context holds dist/amd64/ and dist/arm64/, one per platform;
# TARGETARCH is set by buildx.
#   docker buildx build -f release/Dockerfile --target api    --platform linux/amd64,linux/arm64 .
#   docker buildx build -f release/Dockerfile --target worker --platform linux/amd64,linux/arm64 .

# The API: talks to Postgres and Temporal only. Distroless static: CA certificates (Temporal
# Cloud's TLS), a non-root user, no shell.
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab AS api
ARG TARGETARCH
COPY dist/${TARGETARCH}/repoplane-api /usr/local/bin/repoplane-api
ENTRYPOINT ["/usr/local/bin/repoplane-api"]
CMD ["serve"]

# The worker: needs git on its PATH (ls-remote, shallow fetches) and CA certificates for forges.
FROM alpine:3.23@sha256:469c9ea410b9215eaee7976ba6c0639039b444be8e5d638f7abbada189971eb2 AS worker
RUN apk add --no-cache git ca-certificates \
 && adduser -D -u 65532 repoplane
ARG TARGETARCH
COPY dist/${TARGETARCH}/repoplane-worker /usr/local/bin/repoplane-worker
USER repoplane
WORKDIR /home/repoplane
ENTRYPOINT ["/usr/local/bin/repoplane-worker"]
