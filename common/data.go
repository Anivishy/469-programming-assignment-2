package common

type TaskType string

const (
	MapTask TaskType = "map"
	ReduceTask TaskType = "reduce"
	WaitTask TaskType = "wait"
	DoneTask TaskType = "done"
)

//task api
type TaskRequest struct {
	WorkerID int
}

type TaskResponse struct {
	TaskType TaskType
	TaskId int
	FileName string
	ReduceID int
	NumMap int
	NumReduce int
}

//task completion api
type TaskDoneRequest struct {
	WorkerID int
	TaskType TaskType
	TaskID int
}

type TaskDoneResponse struct {
	Complete bool
}