package coordinator

import (
	"bufio"
	"fmt"
	"log"
	"map_reduce/common"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"sync"
)

type PendingTask struct {
	id          int
	file        string
	taskType    common.TaskType
	status      string
	ownerWorker int
}

type CoordinatorAPI struct {
	Tasks             []PendingTask
	M                 int
	R                 int
	numWorkers        int
	CompleteTaskCount int
	TasksComplete     bool
	currentPhase      common.TaskType
	mu                sync.Mutex
}

func (coord *CoordinatorAPI) GetWork(request common.TaskRequest, response *common.TaskResponse) error {
	coord.mu.Lock()
	defer coord.mu.Unlock()

	*response = common.TaskResponse{
		TaskType:  common.WaitTask,
		ReduceID:  -1,
		NumMap:    coord.M,
		NumReduce: coord.R,
	}

	if coord.TasksComplete {
		if coord.currentPhase == common.MapTask {
			coord.initializeReduceTasks()
		} else {
			response.TaskType = common.DoneTask
			return nil
		}
	}

	for i := range len(coord.Tasks) {
		if coord.Tasks[i].status != "idle" || coord.Tasks[i].ownerWorker != request.WorkerID {
			continue
		}

		response.TaskType = coord.Tasks[i].taskType
		response.TaskId = coord.Tasks[i].id
		response.FileName = coord.Tasks[i].file
		response.OwnerWorker = coord.Tasks[i].ownerWorker
		if coord.Tasks[i].taskType == common.ReduceTask {
			response.ReduceID = coord.Tasks[i].id
		}
		coord.Tasks[i].status = "working"
		return nil
	}

	return nil
}

func (coord *CoordinatorAPI) CompleteWork(request common.TaskDoneRequest, response *common.TaskDoneResponse) error {
	coord.mu.Lock()
	defer coord.mu.Unlock()

	if request.TaskID < 0 || request.TaskID >= len(coord.Tasks) {
		response.Complete = false
		return fmt.Errorf("invalid task id %d", request.TaskID)
	}

	if coord.Tasks[request.TaskID].status != "complete" {
		coord.CompleteTaskCount += 1
		coord.Tasks[request.TaskID].status = "complete"
	}
	if coord.CompleteTaskCount == len(coord.Tasks) {
		coord.TasksComplete = true
	}
	response.Complete = true
	return nil
}

func (coord *CoordinatorAPI) initializeReduceTasks() {
	coord.Tasks = nil
	coord.CompleteTaskCount = 0
	coord.TasksComplete = false
	coord.currentPhase = common.ReduceTask

	for i := 0; i < coord.R; i++ {
		coord.Tasks = append(coord.Tasks, PendingTask{
			id:          i,
			file:        "",
			taskType:    common.ReduceTask,
			status:      "idle",
			ownerWorker: (i % coord.numWorkers) + 1,
		})
	}
}

func StartCoordinator(m int, r int, numWorkers int, file *os.File) {
	if numWorkers < 1 {
		numWorkers = 1
	}

	if file != nil {
		fmt.Println("Splitting input file...")
		splitFiles(m, file)
		fmt.Println("Input file splitting completed.")
	}

	coord := CoordinatorAPI{
		M:            m,
		R:            r,
		numWorkers:   numWorkers,
		currentPhase: common.MapTask,
	}
	for i := 0; i < m; i++ {
		coord.Tasks = append(coord.Tasks, PendingTask{
			id:          i,
			file:        fmt.Sprintf("split-%v", i),
			taskType:    common.MapTask,
			status:      "idle",
			ownerWorker: (i % numWorkers) + 1,
		})
	}

	err := rpc.Register(&coord)
	if err != nil {
		panic(fmt.Sprintf("Failed to register RPC service: %v", err))
	}

	listenAddr := os.Getenv("COORDINATOR_LISTEN_ADDR")
	if listenAddr == "" {
		listenAddr = ":8080"
	}

	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		panic(fmt.Sprintf("Failed to listen on port 8080: %v", err))
	}

	fmt.Printf("Server ready to delegate tasks to workers, listening on %s\n", listenAddr)

	for {
		connection, err := listener.Accept()
		if err != nil {
			log.Printf("Failed connection attempt %v", err)
			continue
		}
		fmt.Println("Accepted new worker connection...")

		go rpc.ServeConn(connection)
	}
}

func splitFiles(partitions int, file *os.File) {
	var line_count int = 0
	var lines_per_partition int = 0

	inputPath, err := filepath.Abs(file.Name())
	if err != nil {
		panic(fmt.Sprintf("Error resolving input file path: %v", err))
	}
	baseDir := filepath.Dir(inputPath)

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line_count++
	}

	if err := scanner.Err(); err != nil {
		panic(fmt.Sprintf("Error while counting lines: %v", err))
	}

	if _, err := file.Seek(0, 0); err != nil {
		panic(fmt.Sprintf("Error rewinding input file: %v", err))
	}

	lines_per_partition = line_count / partitions

	if lines_per_partition == 0 {
		lines_per_partition = 1
	}

	//init scanner that will loop read specific segments and writer that
	// will write to the partitioned file
	partition_scanner := bufio.NewScanner(file)
	var partition_writer *bufio.Writer
	var partition_file *os.File
	var completed_partition_count int = 0
	var lines_parsed int = 0

	for partition_scanner.Scan() {
		if partition_writer == nil ||
			(lines_parsed > 0 &&
				completed_partition_count < partitions &&
				(lines_parsed%lines_per_partition) == 0) {

			if completed_partition_count >= partitions {
				break
			}

			if partition_writer != nil {
				if err := partition_writer.Flush(); err != nil {
					panic(fmt.Sprintf("Error flushing partition file #%v: %v",
						completed_partition_count-1, err))
				}

				if err := partition_file.Close(); err != nil {
					panic(fmt.Sprintf("Error closing partition file #%v: %v",
						completed_partition_count-1, err))
				}
			}

			partition_file_name := filepath.Join(baseDir, fmt.Sprintf("split-%v", completed_partition_count))
			partition_file, err = os.OpenFile(partition_file_name,
				os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)

			if err != nil {
				panic(fmt.Sprintf("Error init partition file #%v: %v",
					completed_partition_count, err))
			}

			partition_writer = bufio.NewWriter(partition_file)
			completed_partition_count++
		}

		if _, err := partition_writer.WriteString(partition_scanner.Text() + "\n"); err != nil {
			panic(fmt.Sprintf("Error writing to partition file #%v: %v",
				completed_partition_count-1, err))
		}

		lines_parsed++
	}

	if partition_writer != nil {
		if err := partition_writer.Flush(); err != nil {
			panic(fmt.Sprintf("Error flushing partition file #%v: %v",
				completed_partition_count-1, err))
		}

		if err := partition_file.Close(); err != nil {
			panic(fmt.Sprintf("Error closing partition file #%v: %v",
				completed_partition_count-1, err))
		}
	}

	if err := partition_scanner.Err(); err != nil {
		panic(fmt.Sprintf("Error while splitting file: %v", err))
	}
}
