# Huawei Cloud OBS Parallel Deletion Tool

This tool demonstrates how to implement high-performance, parallel deletion of objects from Huawei Cloud Object Storage Service (OBS) using the Go SDK with concurrency patterns.

## Features

- **Parallel Processing**: Uses worker pools with goroutines for concurrent deletion
- **Batch Operations**: Splits large deletions into optimal batches (up to 1000 objects per API call)
- **Error Handling**: Comprehensive error handling with retry logic
- **Multiple Modes**:
  - Prefix-based deletion
  - List-based deletion from file
  - Interactive mode
- **Dry Run**: Preview what would be deleted without actually deleting
- **Graceful Shutdown**: Handles Ctrl+C gracefully
- **Progress Tracking**: Detailed reporting of deletion results

## Prerequisites

1. **Huawei Cloud Account** with OBS service enabled
2. **Access Key (AK) and Secret Key (SK)** with appropriate permissions
3. **Go 1.21 or higher**
4. **OBS Bucket with objects to delete**

## Installation

1. Clone or download the project
2. Install dependencies:
```bash
go mod tidy
```

3. Build the application:
```bash
go build -o obs-deleter
```

## Configuration

Set the following environment variables:

```bash
export OBS_ACCESS_KEY="your_access_key_here"
export OBS_SECRET_KEY="your_secret_key_here"
export OBS_ENDPOINT="https://your-endpoint.com"
export OBS_BUCKET="your-bucket-name"
```

To get your credentials:
1. Log in to Huawei Cloud Console
2. Go to "My Settings" → "Access Keys"
3. Create or copy your AK/SK
4. Find your OBS endpoint in the OBS console

## Usage

### 1. Show Configuration
```bash
./obs-deleter -show-config
```

### 2. Delete by Prefix (Recommended for bulk deletion)
```bash
# Dry run to see what would be deleted
./obs-deleter -mode=prefix -prefix="logs/2024/" -dry-run -verbose

# Actual deletion
./obs-deleter -mode=prefix -prefix="logs/2024/" -workers=10
```

### 3. Delete from File List
Create a file with object keys (one per line):
```bash
# objects.txt
logs/app1.log
logs/app2.log
temp/file1.txt
temp/file2.txt
```

Then run:
```bash
# Dry run
./obs-deleter -mode=list -file=objects.txt -dry-run

# Actual deletion
./obs-deleter -mode=list -file=objects.txt -workers=5
```

### 4. Interactive Mode
```bash
./obs-deleter -mode=interactive
```

### 5. Command Line Options

```
-mode string
      Deletion mode: 'prefix', 'list', or 'interactive' (default "prefix")
-prefix string
      Object prefix to delete (required for prefix mode)
-file string
      File containing object keys to delete (one per line)
-workers int
      Number of concurrent workers (default 5)
-dry-run
      Preview what would be deleted without actually deleting
-verbose
      Enable verbose logging
-show-config
      Show current configuration and exit
```

## Architecture

### Worker Pool Pattern
The tool uses a worker pool pattern with the following components:

1. **Task Distribution**: Objects are split into batches of up to 1000 objects
2. **Worker Goroutines**: Multiple goroutines process deletion batches concurrently
3. **Channel Communication**: Safe communication between goroutines
4. **Result Collection**: Aggregates results from all workers

### Concurrency Strategy
- **Batching**: Groups objects into batches of 1000 (OBS API limit)
- **Parallel Processing**: Multiple workers process batches simultaneously
- **Configurable Concurrency**: Adjust worker count based on your needs
- **Rate Limiting**: Built-in retry delays prevent overwhelming the API

### Error Handling
- **Individual Object Tracking**: Each object's deletion status is tracked
- **Batch-level Retries**: Failed batches are retried with exponential backoff
- **Comprehensive Logging**: Detailed error reporting for troubleshooting

## Performance Considerations

### Recommended Settings
- **Small Objects (<10K)**: 3-5 workers
- **Medium Objects (10K-100K)**: 5-10 workers
- **Large Objects (>100K)**: 10-20 workers

### Best Practices
1. **Start with dry-run** to verify what will be deleted
2. **Use appropriate worker count** based on your object count
3. **Monitor OBS API limits** to avoid rate limiting
4. **Test with small batches** before large-scale deletions

## Example Output

```
=== Deletion Summary ===
Total Objects: 15000
Successfully Deleted: 14987
Failed: 13
Duration: 2m45s
Success Rate: 99.91%

Failed Objects:
- logs/app1.log: OBS Error: NoSuchKey - The specified key does not exist
- temp/cache.dat: OBS Error: AccessDenied - Access Denied
```

## Error Handling

The tool handles various error scenarios:
- **Network Issues**: Automatic retry with exponential backoff
- **API Rate Limits**: Built-in delays between retries
- **Permission Errors**: Clear error messages for troubleshooting
- **Missing Objects**: Gracefully handled without failing the entire operation

## Troubleshooting

### Common Issues

1. **Connection Failed**
   - Verify your credentials (AK/SK)
   - Check your endpoint URL
   - Ensure you have proper bucket permissions

2. **Access Denied**
   - Verify your IAM permissions
   - Check bucket policies
   - Ensure you have `obs:object:DeleteObject` permission

3. **Performance Issues**
   - Increase worker count
   - Check network latency
   - Monitor API rate limits

## Contributing

Feel free to submit issues and enhancement requests!

## License

This project is provided as an example implementation. Feel free to use and modify according to your needs.