package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	// Command line flags
	var (
		mode       = flag.String("mode", "prefix", "Deletion mode: 'prefix', 'list', or 'interactive'")
		prefix     = flag.String("prefix", "", "Object prefix to delete (required for prefix mode)")
		listFile   = flag.String("file", "", "File containing object keys to delete (one per line)")
		workers    = flag.Int("workers", 5, "Number of concurrent workers")
		dryRun     = flag.Bool("dry-run", false, "Preview what would be deleted without actually deleting")
		verbose    = flag.Bool("verbose", false, "Enable verbose logging")
		showConfig = flag.Bool("show-config", false, "Show current configuration and exit")
	)
	flag.Parse()

	// Show configuration if requested
	if *showConfig {
		config := LoadConfigFromEnv()
		fmt.Printf("OBS Configuration:\n")
		fmt.Printf("  Endpoint: %s\n", config.Endpoint)
		fmt.Printf("  Bucket: %s\n", config.Bucket)
		fmt.Printf("  Worker Count: %d\n", *workers)
		fmt.Printf("  Access Key: %s...\n", config.AccessKey[:min(8, len(config.AccessKey))])
		return
	}

	// Load configuration
	config := LoadConfigFromEnv()
	config.WorkerCount = *workers

	// Create OBS client
	client, err := NewOBSClient(config)
	if err != nil {
		log.Fatalf("Failed to create OBS client: %v", err)
	}
	defer client.Close()

	// Test connection
	if err := client.TestConnection(); err != nil {
		log.Fatalf("Failed to connect to OBS: %v", err)
	}

	// Create parallel deleter
	deleter := NewParallelDeleter(client)

	// Setup context with cancellation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigChan
		log.Printf("Received signal: %v, cancelling operations...", sig)
		cancel()
	}()

	// Execute based on mode
	switch *mode {
	case "prefix":
		if *prefix == "" {
			log.Fatal("Prefix is required when using prefix mode. Use -prefix flag.")
		}
		deleteByPrefix(ctx, deleter, *prefix, *dryRun, *verbose)

	case "list":
		if *listFile == "" {
			log.Fatal("File path is required when using list mode. Use -file flag.")
		}
		deleteFromFile(ctx, deleter, *listFile, *dryRun, *verbose)

	case "interactive":
		interactiveMode(ctx, deleter, *dryRun, *verbose)

	default:
		log.Fatalf("Unknown mode: %s. Use 'prefix', 'list', or 'interactive'", *mode)
	}
}

func deleteByPrefix(ctx context.Context, deleter *ParallelDeleter, prefix string, dryRun, verbose bool) {
	fmt.Printf("\n=== Delete by Prefix Mode ===\n")
	fmt.Printf("Prefix: %s\n", prefix)
	fmt.Printf("Dry Run: %v\n", dryRun)

	if dryRun {
		// Preview what would be deleted
		objectKeys, err := deleter.listObjectsWithPrefix(prefix)
		if err != nil {
			log.Fatalf("Failed to list objects: %v", err)
		}

		fmt.Printf("\nObjects to be deleted (%d):\n", len(objectKeys))
		if verbose {
			for _, key := range objectKeys {
				fmt.Printf("  - %s\n", key)
			}
		} else {
			// Show first 10 and last 10 if there are many
			if len(objectKeys) > 20 {
				for i := 0; i < 10; i++ {
					fmt.Printf("  - %s\n", objectKeys[i])
				}
				fmt.Printf("  ... (%d more objects) ...\n", len(objectKeys)-20)
				for i := len(objectKeys) - 10; i < len(objectKeys); i++ {
					fmt.Printf("  - %s\n", objectKeys[i])
				}
			} else {
				for _, key := range objectKeys {
					fmt.Printf("  - %s\n", key)
				}
			}
		}
		return
	}

	// Perform actual deletion
	result, err := deleter.DeleteObjectsWithPrefix(ctx, prefix)
	if err != nil {
		log.Fatalf("Failed to delete objects: %v", err)
	}

	result.PrintSummary()
}

func deleteFromFile(ctx context.Context, deleter *ParallelDeleter, filename string, dryRun, verbose bool) {
	fmt.Printf("\n=== Delete from File Mode ===\n")
	fmt.Printf("File: %s\n", filename)
	fmt.Printf("Dry Run: %v\n", dryRun)

	// Read object keys from file
	objectKeys, err := readObjectKeysFromFile(filename)
	if err != nil {
		log.Fatalf("Failed to read object keys from file: %v", err)
	}

	fmt.Printf("Loaded %d object keys from file\n", len(objectKeys))

	if dryRun {
		fmt.Printf("\nObjects to be deleted:\n")
		for _, key := range objectKeys {
			fmt.Printf("  - %s\n", key)
		}
		return
	}

	// Perform actual deletion
	result, err := deleter.DeleteObjects(ctx, objectKeys)
	if err != nil {
		log.Fatalf("Failed to delete objects: %v", err)
	}

	result.PrintSummary()
}

func interactiveMode(ctx context.Context, deleter *ParallelDeleter, dryRun, verbose bool) {
	fmt.Printf("\n=== Interactive Mode ===\n")
	fmt.Printf("This mode allows you to input object prefixes or keys interactively.\n")
	fmt.Printf("Type 'quit' or 'exit' to exit.\n\n")

	for {
		select {
		case <-ctx.Done():
			fmt.Printf("Operation cancelled.\n")
			return
		default:
			fmt.Print("Enter object prefix or key (or 'quit' to exit): ")
			var input string
			fmt.Scanln(&input)
			input = strings.TrimSpace(input)

			if input == "" {
				continue
			}

			if input == "quit" || input == "exit" {
				fmt.Printf("Exiting interactive mode.\n")
				return
			}

			// Check if it looks like a prefix (ends with /) or a specific object
			if strings.HasSuffix(input, "/") {
				// Treat as prefix
				fmt.Printf("Deleting objects with prefix: %s\n", input)
				if dryRun {
					objectKeys, err := deleter.listObjectsWithPrefix(input)
					if err != nil {
						fmt.Printf("Error listing objects: %v\n", err)
						continue
					}
					fmt.Printf("Would delete %d objects.\n", len(objectKeys))
					if verbose {
						for _, key := range objectKeys {
							fmt.Printf("  - %s\n", key)
						}
					}
				} else {
					start := time.Now()
					result, err := deleter.DeleteObjectsWithPrefix(ctx, input)
					if err != nil {
						fmt.Printf("Error: %v\n", err)
						continue
					}
					fmt.Printf("Completed in %v\n", time.Since(start))
					result.PrintSummary()
				}
			} else {
				// Treat as specific object key
				fmt.Printf("Deleting object: %s\n", input)
				if dryRun {
					fmt.Printf("Would delete object: %s\n", input)
				} else {
					start := time.Now()
					result, err := deleter.DeleteObjects(ctx, []string{input})
					if err != nil {
						fmt.Printf("Error: %v\n", err)
						continue
					}
					fmt.Printf("Completed in %v\n", time.Since(start))
					result.PrintSummary()
				}
			}

			fmt.Println()
		}
	}
}

func readObjectKeysFromFile(filename string) ([]string, error) {
	content, err := os.ReadFile(filename)
	if err != nil {
		return nil, err
	}

	lines := strings.Split(string(content), "\n")
	var keys []string

	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line != "" && !strings.HasPrefix(line, "#") {
			keys = append(keys, line)
		}
	}

	return keys, nil
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
