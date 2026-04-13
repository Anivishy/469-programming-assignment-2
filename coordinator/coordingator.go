package coordinator

import (
	"bufio"
	"fmt"
	"map_reduce/common"
	"net/rpc"
	"os"
	"net"
	"log"
	"sync"
)

type PendingTask struct {
	id int
	file string
	taskType common.TaskType
	status string
}

type CoordinatorAPI struct {
	Tasks []PendingTask
	M int
	R int
	CompleteTaskCount int
	TasksComplete bool
	mu sync.Mutex
}

func (coord *CoordinatorAPI) GetWork(request common.TaskRequest, response *common.TaskResponse) error {
	coord.mu.Lock()
	defer coord.mu.Unlock()
	for i := range len(coord.Tasks) {
		if coord.Tasks[i].status == "idle"{
			response.TaskType = coord.Tasks[i].taskType
			response.TaskId = coord.Tasks[i].id
			response.FileName = coord.Tasks[i].file
			response.ReduceID = -1
			response.NumMap = coord.M
			response.NumReduce = coord.R
			coord.Tasks[i].status = "working"
			return nil
		}
	}
	response.TaskType = common.WaitTask
	return nil
}

func (coord *CoordinatorAPI) CompleteWork(request common.TaskDoneRequest, response *common.TaskDoneResponse) error{
	coord.mu.Lock()
	defer coord.mu.Unlock()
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

func StartCoordinator(m int, r int, file *os.File) {
	fmt.Println("Splitting input file...")
	splitFiles(m, file)
	fmt.Println("Input file splitting completed.")
	coord := CoordinatorAPI{}
	coord.M = m
	coord.R = r
	var task_id_counter int = 0
	for i := range m {
		coord.Tasks = append(coord.Tasks, PendingTask{task_id_counter, fmt.Sprintf("split-%v", i), common.MapTask, "idle"})
		task_id_counter ++
	}

	err := rpc.Register(&coord)
	if err != nil {
		panic(fmt.Sprintf("Failed to register RPC service: %v", err))
	}

	listener, err := net.Listen("tcp", "localhost:8080")
	if err != nil {
		panic(fmt.Sprintf("Failed to listen on port 8080: %v", err))
	}

	fmt.Println("Server ready to delegate tasks to workers, listening for requests on port 8080")

	for {
		connection, err := listener.Accept()
		if err != nil {
			log.Printf("Failed connection attempt %v", err)
		}
		fmt.Println("Accepted new worker connection...")

		go rpc.ServeConn(connection)
	}
}

func splitFiles(partitions int, file *os.File){
	var line_count int = 0
	var lines_per_partition int = 0

	scanner := bufio.NewScanner(file)
	for scanner.Scan(){
		line_count ++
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
	var err error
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
							completed_partition_count - 1, err))
				}

				if err := partition_file.Close(); err != nil {
					panic(fmt.Sprintf("Error closing partition file #%v: %v", 
							completed_partition_count - 1, err))
				}
			}

			partition_file_name := fmt.Sprintf("split-%v", completed_partition_count)
			partition_file, err = os.OpenFile(partition_file_name, 
								os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)

			if err != nil{
				panic(fmt.Sprintf("Error init partition file #%v: %v", 
									completed_partition_count, err))
			}
			
			partition_writer = bufio.NewWriter(partition_file)
			completed_partition_count ++
		}

		if _, err := partition_writer.WriteString(partition_scanner.Text() + "\n"); err != nil {
			panic(fmt.Sprintf("Error writing to partition file #%v: %v", 
								completed_partition_count - 1, err))
		}

		lines_parsed ++
	}

	if partition_writer != nil {
		if err := partition_writer.Flush(); err != nil {
			panic(fmt.Sprintf("Error flushing partition file #%v: %v", 
								completed_partition_count - 1, err))
		}

		if err := partition_file.Close(); err != nil {
			panic(fmt.Sprintf("Error closing partition file #%v: %v", 
								completed_partition_count - 1, err))
		}
	}

	if err := partition_scanner.Err(); err != nil {
		panic(fmt.Sprintf("Error while splitting file: %v", err))
	}
}
