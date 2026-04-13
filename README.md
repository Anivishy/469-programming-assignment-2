# Project 2

## Usage

This project is meant to be run with 1 coordinator and 3 workers in separate terminals.

Before starting, make sure you are in the project root:

```powershell
cd path\to\469-programming-assignment-2
```

If you want a clean run, delete the old generated files first:

Also make sure nothing else is already using port `8080`.

## Start the coordinator

Open the first terminal and run:

```powershell
go run main.go
```

This will:

- split `input.txt` into `split-*`
- start the coordinator RPC server on port `8080`
- wait for workers to ask for tasks

## Start the workers

Open 3 more terminals and run these from the worker dir found in the project root:

```powershell
go run worker.go 1
```

```powershell
go run worker.go 2
```

```powershell
go run worker.go 3
```

Each worker will:

- connect to the coordinator
- ask for work in a loop
- run map tasks first (handled by coordinator)
- then run reduce tasks
- exit once the coordinator returns `DoneTask`

## Result

If everything worked, you should end up with:

- `mr-out-0`
- `mr-out-1`
- `mr-out-2`

Those are the final reducer output files.

You will also see all the generate split and intermediate files if you would like to observer steps in between.

Source for sample input text: `https://tiptap.dev/docs/examples/basics/long-texts`
