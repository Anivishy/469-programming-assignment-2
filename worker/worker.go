package main

import (
	"bufio"
	"fmt"
	"hash/fnv"
	"log"
	"map_reduce/common"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
)

type WorkerAPI struct {
	dataDir string
}

func main() {
	dataDir := getEnvOrDefault("WORKER_DATA_DIR", ".")
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		log.Fatalf("failed to initialize worker data directory: %v", err)
	}

	startWorkerServer(dataDir)

	client, err := rpc.Dial("tcp", getEnvOrDefault("COORDINATOR_ADDR", "localhost:8080"))
	if err != nil {
		log.Fatalf("failed to connect to server: %v", err)
	}
	defer client.Close()

	request := common.TaskRequest{WorkerID: getWorkerID()}

	for {
		var response common.TaskResponse
		err = client.Call("CoordinatorAPI.GetWork", request, &response)
		if err != nil {
			log.Fatalf("RPC call failed: %v", err)
		}

		if response.TaskType == common.MapTask {
			err = executeMapTask(response)
			if err != nil {
				log.Printf("map task failed: %v", err)
				time.Sleep(time.Second)
				continue
			}

			doneReq := common.TaskDoneRequest{
				WorkerID: request.WorkerID,
				TaskType: common.MapTask,
				TaskID:   response.TaskId,
			}
			var doneResp common.TaskDoneResponse
			err = client.Call("CoordinatorAPI.CompleteWork", doneReq, &doneResp)
			if err != nil {
				log.Printf("failed to report map completion: %v", err)
			}
		}
		if response.TaskType == common.ReduceTask {
			err = executeReduceTask(response)
			if err != nil {
				log.Printf("reduce task failed: %v", err)
				time.Sleep(time.Second)
				continue
			}

			doneReq := common.TaskDoneRequest{
				WorkerID: request.WorkerID,
				TaskType: common.ReduceTask,
				TaskID:   response.TaskId,
			}
			var doneResp common.TaskDoneResponse
			err = client.Call("CoordinatorAPI.CompleteWork", doneReq, &doneResp)
			if err != nil {
				log.Printf("failed to report reduce completion: %v", err)
			}
		}

		if response.TaskType == common.WaitTask {
			time.Sleep(time.Second)
		}

		if response.TaskType == common.DoneTask {
			if os.Getenv("KEEP_ALIVE") == "1" {
				for {
					time.Sleep(time.Hour)
				}
			}
			break
		}
	}
}

func executeMapTask(task common.TaskResponse) error {
	inputFile, err := os.Open(filepath.Join(getEnvOrDefault("WORKER_DATA_DIR", "."), task.FileName))
	if err != nil {
		return err
	}
	defer inputFile.Close()

	baseDir := getEnvOrDefault("WORKER_DATA_DIR", ".")
	writers := make([]*bufio.Writer, task.NumReduce)
	files := make([]*os.File, task.NumReduce)
	fileNames := make([]string, task.NumReduce)

	for r := 0; r < task.NumReduce; r++ {
		name := filepath.Join(baseDir, fmt.Sprintf("intermediate-%d-%d", task.TaskId, r))
		f, err := os.Create(name)
		if err != nil {
			return err
		}
		files[r] = f
		writers[r] = bufio.NewWriter(f)
		fileNames[r] = name
	}

	scanner := bufio.NewScanner(inputFile)
	scanner.Split(bufio.ScanWords)

	for scanner.Scan() {
		word := normalizeWord(scanner.Text())
		if word == "" {
			continue
		}
		reducer := hash_helper(word) % task.NumReduce
		_, err := writers[reducer].WriteString(fmt.Sprintf("%s %d\n", word, 1))
		if err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}

	for i := range task.NumReduce {
		if err := writers[i].Flush(); err != nil {
			return err
		}
		if err := files[i].Close(); err != nil {
			return err
		}
	}

	var transferWG sync.WaitGroup
	transferErrs := make(chan error, task.NumReduce)

	for reduceID := 0; reduceID < task.NumReduce; reduceID++ {
		if reducerOwner(reduceID, getEnvInt("NUM_WORKERS", 3)) == getWorkerID() {
			continue
		}

		transferWG.Add(1)
		go func(reduceID int, name string) {
			defer transferWG.Done()
			transferErrs <- transferIntermediateFile(task.TaskId, reduceID, name)
		}(reduceID, fileNames[reduceID])
	}

	transferWG.Wait()
	close(transferErrs)

	for err := range transferErrs {
		if err != nil {
			return err
		}
	}

	return nil
}

func hash_helper(s string) int {
	h := fnv.New32a()
	h.Write([]byte(s))
	return int(h.Sum32() & 0x7fffffff)
}

func normalizeWord(s string) string {
	s = strings.ToLower(s)
	s = strings.TrimFunc(s, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r)
	})
	return s
}

func executeReduceTask(task common.TaskResponse) error {
	counts := make(map[string]int)
	baseDir := getEnvOrDefault("WORKER_DATA_DIR", ".")

	for mapID := 0; mapID < task.NumMap; mapID++ {
		name := filepath.Join(baseDir, fmt.Sprintf("intermediate-%d-%d", mapID, task.ReduceID))
		f, err := os.Open(name)
		if err != nil {
			return err
		}

		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			var word string
			var count int
			_, err := fmt.Sscanf(scanner.Text(), "%s %d", &word, &count)
			if err != nil {
				f.Close()
				return err
			}
			counts[word] += count
		}

		if err := scanner.Err(); err != nil {
			f.Close()
			return err
		}
		f.Close()
	}

	outName := filepath.Join(baseDir, fmt.Sprintf("mr-out-%d", task.ReduceID))
	outFile, err := os.Create(outName)
	if err != nil {
		return err
	}
	defer outFile.Close()

	writer := bufio.NewWriter(outFile)

	keys := make([]string, 0, len(counts))
	for word := range counts {
		keys = append(keys, word)
	}
	sort.Strings(keys)

	for _, word := range keys {
		_, err := writer.WriteString(fmt.Sprintf("%s %d\n", word, counts[word]))
		if err != nil {
			return err
		}
	}

	return writer.Flush()
}

func (worker *WorkerAPI) StoreIntermediate(request common.IntermediateTransferRequest, response *common.IntermediateTransferResponse) error {
	fileName := filepath.Join(worker.dataDir, fmt.Sprintf("intermediate-%d-%d", request.MapTaskID, request.ReduceID))
	file, err := os.Create(fileName)
	if err != nil {
		return err
	}
	defer file.Close()

	if _, err := file.WriteString(request.Data); err != nil {
		return err
	}

	response.Stored = true
	return nil
}

func startWorkerServer(dataDir string) {
	api := &WorkerAPI{dataDir: dataDir}
	if err := rpc.Register(api); err != nil {
		log.Fatalf("failed to register worker RPC server: %v", err)
	}

	listenAddr := ":" + getEnvOrDefault("WORKER_RPC_PORT", "9090")
	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		log.Fatalf("failed to listen for worker RPCs: %v", err)
	}

	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				log.Printf("failed worker RPC connection: %v", err)
				continue
			}

			go rpc.ServeConn(connection)
		}
	}()
}

func transferIntermediateFile(mapTaskID int, reduceID int, fileName string) error {
	data, err := os.ReadFile(fileName)
	if err != nil {
		return err
	}

	client, err := rpc.Dial("tcp", workerAddress(reducerOwner(reduceID, getEnvInt("NUM_WORKERS", 3))))
	if err != nil {
		return err
	}
	defer client.Close()

	request := common.IntermediateTransferRequest{
		FromWorkerID: getWorkerID(),
		MapTaskID:    mapTaskID,
		ReduceID:     reduceID,
		Data:         string(data),
	}
	var response common.IntermediateTransferResponse
	return client.Call("WorkerAPI.StoreIntermediate", request, &response)
}

func reducerOwner(reduceID int, numWorkers int) int {
	return (reduceID % numWorkers) + 1
}

func workerAddress(workerID int) string {
	return fmt.Sprintf("%s%d:%s",
		getEnvOrDefault("WORKER_HOST_PREFIX", "worker"),
		workerID,
		getEnvOrDefault("WORKER_RPC_PORT", "9090"))
}

func getWorkerID() int {
	if value := os.Getenv("WORKER_ID"); value != "" {
		workerID, err := strconv.Atoi(value)
		if err != nil {
			log.Fatalf("invalid WORKER_ID value %q: %v", value, err)
		}
		return workerID
	}

	if len(os.Args) > 1 {
		workerID, err := strconv.Atoi(os.Args[1])
		if err != nil {
			log.Fatalf("invalid worker id %q: %v", os.Args[1], err)
		}
		return workerID
	}

	return os.Getpid()
}

func getEnvInt(name string, fallback int) int {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}

	parsed, err := strconv.Atoi(value)
	if err != nil {
		log.Fatalf("invalid integer value for %s: %v", name, err)
	}

	return parsed
}

func getEnvOrDefault(name string, fallback string) string {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}

	return value
}
