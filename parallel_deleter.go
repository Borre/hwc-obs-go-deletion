package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/huaweicloud/huaweicloud-sdk-go-obs/obs"
)

// DeletionResult represents the result of a deletion operation
type DeletionResult struct {
	ObjectKey    string
	Deleted      bool
	Error        error
	Retries      int
	VersionID    string
	DeleteMarker string
}

// BatchDeletionResult represents the result of a batch deletion
type BatchDeletionResult struct {
	DeletedObjects []DeletionResult
	FailedObjects  []DeletionResult
	TotalObjects   int
	TotalDeleted   int
	TotalFailed    int
	Duration       time.Duration
}

// DeletionTask represents a batch of objects to delete
type DeletionTask struct {
	Objects []obs.ObjectToDelete
	BatchID int
}

// ParallelDeleter handles parallel deletion of objects
type ParallelDeleter struct {
	client      *OBSClient
	batchSize   int
	workerCount int
	maxRetries  int
	retryDelay  time.Duration
}

// NewParallelDeleter creates a new parallel deleter
func NewParallelDeleter(client *OBSClient) *ParallelDeleter {
	return &ParallelDeleter{
		client:      client,
		batchSize:   1000, // Max objects per batch delete API call
		workerCount: client.workerNum,
		maxRetries:  3,
		retryDelay:  time.Second * 2,
	}
}

// DeleteObjects deletes multiple objects in parallel
func (pd *ParallelDeleter) DeleteObjects(ctx context.Context, objectKeys []string) (*BatchDeletionResult, error) {
	startTime := time.Now()

	if len(objectKeys) == 0 {
		return &BatchDeletionResult{}, nil
	}

	// Create tasks by splitting objects into batches
	tasks := pd.createDeletionTasks(objectKeys)
	log.Printf("Created %d deletion batches from %d objects", len(tasks), len(objectKeys))

	// Create channels for task distribution and result collection
	taskChan := make(chan DeletionTask, len(tasks))
	resultChan := make(chan DeletionResult, len(objectKeys))
	errorChan := make(chan error, len(tasks))

	// Create wait group to wait for all workers to finish
	var wg sync.WaitGroup

	// Start worker pool
	for i := 0; i < pd.workerCount; i++ {
		wg.Add(1)
		go pd.worker(ctx, &wg, taskChan, resultChan, errorChan)
	}

	// Distribute tasks to workers
	go func() {
		defer close(taskChan)
		for _, task := range tasks {
			select {
			case taskChan <- task:
			case <-ctx.Done():
				return
			}
		}
	}()

	// Wait for all workers to complete
	wg.Wait()
	close(resultChan)
	close(errorChan)

	// Collect results
	result := &BatchDeletionResult{
		TotalObjects: len(objectKeys),
	}

	// Process individual object deletion results
	for deletionResult := range resultChan {
		if deletionResult.Deleted {
			result.DeletedObjects = append(result.DeletedObjects, deletionResult)
			result.TotalDeleted++
		} else {
			result.FailedObjects = append(result.FailedObjects, deletionResult)
			result.TotalFailed++
		}
	}

	// Process batch-level errors
	for err := range errorChan {
		if err != nil {
			log.Printf("Batch error: %v", err)
		}
	}

	result.Duration = time.Since(startTime)

	return result, nil
}

// worker processes deletion tasks
func (pd *ParallelDeleter) worker(ctx context.Context, wg *sync.WaitGroup, taskChan <-chan DeletionTask, resultChan chan<- DeletionResult, errorChan chan<- error) {
	defer wg.Done()

	for task := range taskChan {
		select {
		case <-ctx.Done():
			return
		default:
			err := pd.processBatch(task, resultChan)
			if err != nil {
				errorChan <- fmt.Errorf("batch %d failed: %w", task.BatchID, err)
			}
		}
	}
}

// processBatch processes a single batch of object deletions
func (pd *ParallelDeleter) processBatch(task DeletionTask, resultChan chan<- DeletionResult) error {
	input := &obs.DeleteObjectsInput{
		Bucket:  pd.client.bucket,
		Objects: task.Objects,
	}

	var lastErr error

	// Retry logic
	for attempt := 0; attempt <= pd.maxRetries; attempt++ {
		if attempt > 0 {
			log.Printf("Retrying batch %d (attempt %d/%d)", task.BatchID, attempt+1, pd.maxRetries+1)
			time.Sleep(pd.retryDelay * time.Duration(attempt))
		}

		output, err := pd.client.client.DeleteObjects(input)
		if err != nil {
			lastErr = err
			log.Printf("Batch %d attempt %d failed: %v", task.BatchID, attempt+1, err)
			continue
		}

		// Process successful deletions
		for _, deleted := range output.Deleteds {
			deleteMarkerStr := "false"
			if deleted.DeleteMarker {
				deleteMarkerStr = "true"
			}
			result := DeletionResult{
				ObjectKey:    deleted.Key,
				Deleted:      true,
				VersionID:    deleted.VersionId,
				DeleteMarker: deleteMarkerStr,
			}
			resultChan <- result
		}

		// Process failed deletions within the batch
		for _, errMsg := range output.Errors {
			result := DeletionResult{
				ObjectKey: errMsg.Key,
				Deleted:   false,
				Error:     fmt.Errorf("OBS Error: %s - %s", errMsg.Code, errMsg.Message),
				VersionID: errMsg.VersionId,
			}
			resultChan <- result
		}

		return nil
	}

	// If we get here, all retries failed
	// Mark all objects in batch as failed
	for _, obj := range task.Objects {
		result := DeletionResult{
			ObjectKey: obj.Key,
			Deleted:   false,
			Error:     lastErr,
		}
		resultChan <- result
	}

	return fmt.Errorf("batch %d failed after %d attempts: %w", task.BatchID, pd.maxRetries+1, lastErr)
}

// createDeletionTasks splits object keys into batches
func (pd *ParallelDeleter) createDeletionTasks(objectKeys []string) []DeletionTask {
	var tasks []DeletionTask

	for i := 0; i < len(objectKeys); i += pd.batchSize {
		end := i + pd.batchSize
		if end > len(objectKeys) {
			end = len(objectKeys)
		}

		batch := make([]obs.ObjectToDelete, end-i)
		for j, key := range objectKeys[i:end] {
			batch[j] = obs.ObjectToDelete{Key: key}
		}

		tasks = append(tasks, DeletionTask{
			Objects: batch,
			BatchID: i / pd.batchSize,
		})
	}

	return tasks
}

// DeleteObjectsWithPrefix deletes all objects with a given prefix
func (pd *ParallelDeleter) DeleteObjectsWithPrefix(ctx context.Context, prefix string) (*BatchDeletionResult, error) {
	log.Printf("Listing objects with prefix: %s", prefix)

	objectKeys, err := pd.listObjectsWithPrefix(prefix)
	if err != nil {
		return nil, fmt.Errorf("failed to list objects with prefix %s: %w", prefix, err)
	}

	if len(objectKeys) == 0 {
		log.Printf("No objects found with prefix: %s", prefix)
		return &BatchDeletionResult{}, nil
	}

	log.Printf("Found %d objects with prefix: %s", len(objectKeys), prefix)
	return pd.DeleteObjects(ctx, objectKeys)
}

// listObjectsWithPrefix lists all objects with a given prefix
func (pd *ParallelDeleter) listObjectsWithPrefix(prefix string) ([]string, error) {
	var objectKeys []string

	input := &obs.ListObjectsInput{
		Bucket: pd.client.bucket,
	}
	input.Prefix = prefix
	input.MaxKeys = 1000

	marker := ""
	for {
		if marker != "" {
			input.Marker = marker
		}

		output, err := pd.client.client.ListObjects(input)
		if err != nil {
			return nil, fmt.Errorf("failed to list objects: %w", err)
		}

		for _, obj := range output.Contents {
			objectKeys = append(objectKeys, obj.Key)
		}

		if !output.IsTruncated {
			break
		}

		marker = output.NextMarker
	}

	return objectKeys, nil
}

// PrintSummary prints a summary of the deletion results
func (result *BatchDeletionResult) PrintSummary() {
	fmt.Printf("\n=== Deletion Summary ===\n")
	fmt.Printf("Total Objects: %d\n", result.TotalObjects)
	fmt.Printf("Successfully Deleted: %d\n", result.TotalDeleted)
	fmt.Printf("Failed: %d\n", result.TotalFailed)
	fmt.Printf("Duration: %v\n", result.Duration)
	fmt.Printf("Success Rate: %.2f%%\n", float64(result.TotalDeleted)/float64(result.TotalObjects)*100)

	if result.TotalFailed > 0 {
		fmt.Printf("\nFailed Objects:\n")
		for _, failed := range result.FailedObjects {
			fmt.Printf("- %s: %v\n", failed.ObjectKey, failed.Error)
		}
	}
}
