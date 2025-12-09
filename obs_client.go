package main

import (
	"fmt"
	"log"
	"os"

	"github.com/huaweicloud/huaweicloud-sdk-go-obs/obs"
)

// OBSClient wraps the Huawei Cloud OBS client with configuration
type OBSClient struct {
	client    *obs.ObsClient
	bucket    string
	workerNum int
}

// Config holds OBS connection configuration
type Config struct {
	AccessKey       string
	SecretKey       string
	Endpoint        string
	Bucket          string
	WorkerCount     int
	MaxRetries      int
	ObjectsPerBatch int
}

// NewOBSClient creates a new OBS client with the given configuration
func NewOBSClient(config Config) (*OBSClient, error) {
	// Create OBS client
	client, err := obs.New(
		config.AccessKey,
		config.SecretKey,
		config.Endpoint,
		obs.WithSignature("OBS"), // Use OBS signature
		obs.WithMaxRetryCount(config.MaxRetries),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create OBS client: %w", err)
	}

	// Validate worker count
	if config.WorkerCount <= 0 {
		config.WorkerCount = 5 // Default worker count
	}

	// Validate batch size
	if config.ObjectsPerBatch <= 0 || config.ObjectsPerBatch > 1000 {
		config.ObjectsPerBatch = 1000 // Default and max batch size
	}

	return &OBSClient{
		client:    client,
		bucket:    config.Bucket,
		workerNum: config.WorkerCount,
	}, nil
}

// Close closes the OBS client and releases resources
func (o *OBSClient) Close() {
	// OBS Go SDK doesn't have an explicit Close method
	// But we can add cleanup logic here if needed
}

// LoadConfigFromEnv loads OBS configuration from environment variables
func LoadConfigFromEnv() Config {
	config := Config{
		AccessKey:       os.Getenv("OBS_ACCESS_KEY"),
		SecretKey:       os.Getenv("OBS_SECRET_KEY"),
		Endpoint:        os.Getenv("OBS_ENDPOINT"),
		Bucket:          os.Getenv("OBS_BUCKET"),
		WorkerCount:     5,
		MaxRetries:      3,
		ObjectsPerBatch: 1000,
	}

	// Validate required environment variables
	if config.AccessKey == "" || config.SecretKey == "" || config.Endpoint == "" || config.Bucket == "" {
		log.Fatal("Missing required environment variables: OBS_ACCESS_KEY, OBS_SECRET_KEY, OBS_ENDPOINT, OBS_BUCKET")
	}

	return config
}

// TestConnection tests the connection to OBS
func (o *OBSClient) TestConnection() error {
	// Try to list buckets to test connection
	_, err := o.client.ListBuckets(&obs.ListBucketsInput{})
	if err != nil {
		return fmt.Errorf("failed to connect to OBS: %w", err)
	}

	// Try to access the specific bucket
	_, err = o.client.HeadBucket(o.bucket)
	if err != nil {
		return fmt.Errorf("failed to access bucket %s: %w", o.bucket, err)
	}

	fmt.Printf("Successfully connected to OBS and accessed bucket: %s\n", o.bucket)
	return nil
}
