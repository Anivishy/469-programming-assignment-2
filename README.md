# Project 2 Docker Setup

This branch keeps the existing coordinator/worker structure, but runs the system in Docker containers with worker-to-worker intermediate data transfer over RPC.

## What changed

- The coordinator still assigns tasks, but map and reduce tasks are now pinned to the worker that owns the needed local files.
- Each worker runs its own RPC server so map workers can send `intermediate-*` data directly to the reducer-owner worker.
- Reduce tasks only read local files inside that worker container.
- Docker Compose runs 1 coordinator container and 4 worker containers.

## Prepare input data

The assignment requires the large input file to be split into 64 MB parts and divided across workers. Use the prep tool to generate `docker-data/` before starting Docker:

There is also a helper python script, `generate_random_words.py`, in the tools dir which can be called to generate 1 GB text file of a bunch of words.

```powershell
go run ./tools/prep_docker_data -input C:\path\to\large-input.txt
```

Optional flags:

```powershell
go run ./tools/prep_docker_data -input C:\path\to\large-input.txt -workers 4 -reducers 4 -chunk-mb 64
```

This creates:

- `docker-data/worker-1` through `docker-data/worker-4`
- `docker-data/docker.env`

The generated `docker.env` file tells the coordinator how many map tasks were created.

## Run with Docker

From the project root:

```powershell
docker compose up --build
```

## Output files

Each worker stores its own local files in its mounted `docker-data/worker-*` directory.

- map input splits stay in the worker directory that owns them
- received intermediate files are written there as `intermediate-mapID-reduceID`
- final reducer output files are written as `mr-out-reduceID`

With 4 workers and 4 reducers, the final outputs will be distributed across the worker directories according to reducer ownership.

Also please note that the coordinator and workers all have keep alive set to true, so you know that the program is complete when there are mr-out files in each of the worker dirs.
