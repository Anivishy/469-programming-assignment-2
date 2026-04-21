FROM golang:1.26 AS build

WORKDIR /src

COPY go.mod ./
COPY common ./common
COPY coordinator ./coordinator
COPY worker ./worker
COPY main.go ./

RUN CGO_ENABLED=0 GOOS=linux go build -o /out/coordinator .
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/worker ./worker

FROM debian:bookworm-slim AS coordinator

WORKDIR /app
COPY --from=build /out/coordinator /app/coordinator

ENTRYPOINT ["/app/coordinator"]

FROM debian:bookworm-slim AS worker

WORKDIR /app
COPY --from=build /out/worker /app/worker

ENTRYPOINT ["/app/worker"]
