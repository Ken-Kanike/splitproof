FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY client client
COPY cmd cmd
COPY internal internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/ ./cmd/splitproof ./cmd/splitctl
# A new volume takes over the owner of the directory that it is mounted on, so
# the directory has to exist and belong to the user that runs the server.
RUN mkdir /out/data

FROM scratch
COPY --from=build /out/splitproof /out/splitctl /bin/
COPY --from=build --chown=65532:65532 --chmod=700 /out/data /data
USER 65532:65532
VOLUME /data
EXPOSE 8000 7000
HEALTHCHECK --interval=5s --timeout=4s --start-period=5s \
    CMD ["/bin/splitproof", "-healthcheck", "http://127.0.0.1:8000/healthz"]
ENTRYPOINT ["/bin/splitproof"]
