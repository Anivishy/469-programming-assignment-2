package main

import (
	"map_reduce/common"
	"fmt"
	"time"
	"net/rpc"
	"log"
	"os"
	"bufio"
	"sort"
	"hash/fnv"
	"path/filepath"
	"strconv"
	"strings"
	"unicode"
)

func main() {
	workerID := os.Getpid()
	if len(os.Args) > 1 {
		parsedID, err := strconv.Atoi(os.Args[1])
		if err != nil {
			log.Fatalf("invalid worker id %q: %v", os.Args[1], err)
		}
		workerID = parsedID
	}

	client, err := rpc.Dial("tcp", "localhost:8080")
	if err != nil {
		log.Fatalf("failed to connect to server: %v", err)
	}
	defer client.Close()

	request := common.TaskRequest{WorkerID: workerID}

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
			break
		}
	}
}

func executeMapTask(task common.TaskResponse) error {
	    inputFile, err := os.Open(task.FileName)
	    if err != nil {
	        return err
	    }
	    defer inputFile.Close()

	    baseDir := filepath.Dir(task.FileName)

	    writers := make([]*bufio.Writer, task.NumReduce)
	    files := make([]*os.File, task.NumReduce)

	    for r := 0; r < task.NumReduce; r++ {
	        name := filepath.Join(baseDir, fmt.Sprintf("intermediate-%d-%d", task.TaskId, r))
	        f, err := os.Create(name)
	        if err != nil {
	            return err
	        }
        files[r] = f
        writers[r] = bufio.NewWriter(f)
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
	    baseDir := task.FileName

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
