# VMware-Go-KCL

![technology Go](https://img.shields.io/badge/technology-go-blue.svg)
[![Go Report Card](https://goreportcard.com/badge/github.com/vmware/vmware-go-kcl)](https://goreportcard.com/report/github.com/vmware/vmware-go-kcl)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

## Overview

[Amazon Kinesis](https://aws.amazon.com/kinesis/data-streams/)  enables real-time processing of streaming data at massive scale. Kinesis Streams is useful for rapidly moving data off data producers and then continuously processing the data, be it to transform the data before emitting to a data store, run real-time metrics and analytics, or derive more complex data streams for further processing.

The **VMware Kinesis Client Library for GO** (VMware-Go-KCL) enables Go developers to easily consume and process data from [Amazon Kinesis][kinesis].

**VMware-Go-KCL** brings Go/Kubernetes community with Go language native implementation of KCL matching **exactly the same** API and functional spec of original [Java KCL v2.0](https://docs.aws.amazon.com/streams/latest/dev/kcl-migration.html) without the resource overhead of installing Java based MultiLangDaemon.

Besides, [vmware-go-kcl-v2](https://github.com/vmware/vmware-go-kcl-v2) is the v2 version of VMWare KCL for the Go programming language by utilizing [AWS Go SDK V2](https://github.com/aws/aws-sdk-go-v2). 

# Manual Shard-to-Worker Mapping

## Overview

The Manual Shard-to-Worker Mapping feature allows you to explicitly configure which shards are processed by which workers. This provides fine-grained control over shard assignment, enabling scenarios where:

- Each shard is mapped to a dedicated goroutine/consumer
- You want predictable shard-to-worker assignments (e.g., 2 shards → 2 goroutines or 2 pods)
- You prefer manual configuration over automatic rebalancing when adding new shards

When manual shard mapping is enabled:
- Workers only process shards explicitly mapped to them
- Automatic rebalancing is disabled
- Lease stealing is disabled
- Each shard gets a dedicated goroutine/consumer as configured

## When to Use

Use manual shard mapping when:

1. **Predictable Resource Allocation**: You need predictable resource allocation per shard (e.g., dedicated CPU/memory per shard)
2. **Fixed Worker-to-Shard Ratio**: You want a fixed mapping (e.g., 1:1 shard-to-worker ratio)
3. **Manual Scaling**: You prefer manual control over shard assignment rather than automatic rebalancing
4. **Isolation Requirements**: You need strict isolation between shards (e.g., different processing logic per shard)

**Note**: In automatic mode (default), KCL automatically balances shards across available workers, which is suitable for most use cases. Manual mapping should only be used when you have specific requirements for explicit shard assignment.

## Configuration

### Basic Configuration

Enable manual shard mapping using the `WithManualShardMapping()` builder method:

```go
package main

import (
    "github.com/vmware/vmware-go-kcl/clientlibrary/config"
    wk "github.com/vmware/vmware-go-kcl/clientlibrary/worker"
    kcl "github.com/vmware/vmware-go-kcl/clientlibrary/interfaces"
)

func main() {
    // Define shard-to-worker mapping
    shardMapping := map[string]string{
        "shardId-000000000000": "worker-1",
        "shardId-000000000001": "worker-2",
        "shardId-000000000002": "worker-1",
        "shardId-000000000003": "worker-2",
    }

    // Create KCL configuration with manual shard mapping
    kclConfig := config.NewKinesisClientLibConfig(
        "my-app",           // application name
        "my-stream",        // stream name
        "us-east-1",        // region
        "worker-1",         // worker ID
    ).
        WithManualShardMapping(shardMapping).
        WithInitialPositionInStream(config.LATEST).
        WithMaxRecords(10000).
        WithLogger(logger.GetDefaultLogger())

    // Create record processor factory
    factory := &MyRecordProcessorFactory{}

    // Create and start worker
    worker := wk.NewWorker(factory, kclConfig)
    if err := worker.Start(); err != nil {
        panic(err)
    }

    // ... handle shutdown gracefully
    defer worker.Shutdown()
}
```

### Complete Example: Multiple Workers

Here's a complete example showing how to run multiple workers with manual shard mapping:

```go
package main

import (
    "os"
    "os/signal"
    "syscall"
    "sync"

    "github.com/vmware/vmware-go-kcl/clientlibrary/config"
    wk "github.com/vmware/vmware-go-kcl/clientlibrary/worker"
    kcl "github.com/vmware/vmware-go-kcl/clientlibrary/interfaces"
    "github.com/vmware/vmware-go-kcl/logger"
)

// Example record processor implementation
type MyRecordProcessor struct {
    shardID string
}

func (p *MyRecordProcessor) Initialize(input *kcl.InitializationInput) {
    p.shardID = input.ShardID
    logger.GetDefaultLogger().Infof("Initialized processor for shard: %s", p.shardID)
}

func (p *MyRecordProcessor) ProcessRecords(input *kcl.ProcessRecordsInput) {
    for _, record := range input.Records {
        // Process your records here
        logger.GetDefaultLogger().Infof("Processing record from shard %s: %s", 
            p.shardID, string(record.Data))
    }
    
    // Checkpoint after processing
    input.Checkpointer.Checkpoint(nil)
}

func (p *MyRecordProcessor) Shutdown(input *kcl.ShutdownInput) {
    logger.GetDefaultLogger().Infof("Shutting down processor for shard: %s", p.shardID)
    if input.ShutdownReason == kcl.TERMINATE {
        input.Checkpointer.Checkpoint(nil)
    }
}

// Record processor factory
type MyRecordProcessorFactory struct{}

func (f *MyRecordProcessorFactory) CreateProcessor() kcl.IRecordProcessor {
    return &MyRecordProcessor{}
}

func main() {
    // Define shard-to-worker mapping
    // Worker-1 handles shard-0 and shard-2
    // Worker-2 handles shard-1 and shard-3
    shardMapping := map[string]string{
        "shardId-000000000000": "worker-1",
        "shardId-000000000001": "worker-2",
        "shardId-000000000002": "worker-1",
        "shardId-000000000003": "worker-2",
    }

    // Create logger
    log := logger.GetDefaultLogger()

    // Create workers
    var workers []*wk.Worker
    var wg sync.WaitGroup

    // Start worker-1
    wg.Add(1)
    go func() {
        defer wg.Done()
        kclConfig1 := config.NewKinesisClientLibConfig(
            "my-app",
            "my-stream",
            "us-east-1",
            "worker-1",
        ).
            WithManualShardMapping(shardMapping).
            WithInitialPositionInStream(config.LATEST).
            WithMaxRecords(10000).
            WithLogger(log)

        factory := &MyRecordProcessorFactory{}
        worker1 := wk.NewWorker(factory, kclConfig1)
        workers = append(workers, worker1)

        if err := worker1.Start(); err != nil {
            log.Errorf("Failed to start worker-1: %v", err)
            return
        }
        log.Infof("Worker-1 started")
    }()

    // Start worker-2
    wg.Add(1)
    go func() {
        defer wg.Done()
        kclConfig2 := config.NewKinesisClientLibConfig(
            "my-app",
            "my-stream",
            "us-east-1",
            "worker-2",
        ).
            WithManualShardMapping(shardMapping).
            WithInitialPositionInStream(config.LATEST).
            WithMaxRecords(10000).
            WithLogger(log)

        factory := &MyRecordProcessorFactory{}
        worker2 := wk.NewWorker(factory, kclConfig2)
        workers = append(workers, worker2)

        if err := worker2.Start(); err != nil {
            log.Errorf("Failed to start worker-2: %v", err)
            return
        }
        log.Infof("Worker-2 started")
    }()

    // Wait for workers to initialize
    wg.Wait()

    // Handle graceful shutdown
    sigChan := make(chan os.Signal, 1)
    signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
    <-sigChan

    log.Infof("Shutting down workers...")
    for _, worker := range workers {
        worker.Shutdown()
    }
    log.Infof("All workers shut down")
}
```

### Kubernetes Deployment Example

When deploying to Kubernetes, you can use environment variables or ConfigMaps to configure shard mapping:

```go
package main

import (
    "os"
    "strings"
    "github.com/vmware/vmware-go-kcl/clientlibrary/config"
    wk "github.com/vmware/vmware-go-kcl/clientlibrary/worker"
)

func parseShardMapping(envVar string) map[string]string {
    mapping := make(map[string]string)
    // Format: "shardId-000000000000:worker-1,shardId-000000000001:worker-2"
    pairs := strings.Split(envVar, ",")
    for _, pair := range pairs {
        parts := strings.Split(pair, ":")
        if len(parts) == 2 {
            mapping[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
        }
    }
    return mapping
}

func main() {
    // Get worker ID from pod name (e.g., worker-1, worker-2)
    workerID := os.Getenv("POD_NAME")
    if workerID == "" {
        workerID = "worker-1"
    }

    // Get shard mapping from environment variable or ConfigMap
    shardMappingEnv := os.Getenv("SHARD_MAPPING")
    shardMapping := parseShardMapping(shardMappingEnv)

    kclConfig := config.NewKinesisClientLibConfig(
        os.Getenv("APP_NAME"),
        os.Getenv("STREAM_NAME"),
        os.Getenv("AWS_REGION"),
        workerID,
    ).
        WithManualShardMapping(shardMapping).
        WithInitialPositionInStream(config.LATEST).
        WithLogger(logger.GetDefaultLogger())

    factory := &MyRecordProcessorFactory{}
    worker := wk.NewWorker(factory, kclConfig)
    
    if err := worker.Start(); err != nil {
        panic(err)
    }
    defer worker.Shutdown()

    // ... handle shutdown
}
```

**Kubernetes ConfigMap example:**

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: kcl-shard-mapping
data:
  shard-mapping: |
    shardId-000000000000:worker-1
    shardId-000000000001:worker-2
    shardId-000000000002:worker-1
    shardId-000000000003:worker-2
```

**Kubernetes Deployment example:**

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: kcl-worker
spec:
  replicas: 2
  template:
    spec:
      containers:
      - name: worker
        image: my-kcl-app:latest
        env:
        - name: POD_NAME
          valueFrom:
            fieldRef:
              fieldPath: metadata.name
        - name: APP_NAME
          value: "my-app"
        - name: STREAM_NAME
          value: "my-stream"
        - name: AWS_REGION
          value: "us-east-1"
        - name: SHARD_MAPPING
          valueFrom:
            configMapKeyRef:
              name: kcl-shard-mapping
              key: shard-mapping
```

## Configuration Options

### WithManualShardMapping

```go
WithManualShardMapping(shardToWorkerMapping map[string]string) *KinesisClientLibConfiguration
```

**Parameters:**
- `shardToWorkerMapping`: A map where keys are shard IDs and values are worker IDs
    - Format: `map[string]string{"shardId-000000000000": "worker-1", ...}`
    - Passing `nil` disables manual shard mapping

**Example:**
```go
// Enable manual mapping
shardMapping := map[string]string{
    "shardId-000000000000": "worker-1",
    "shardId-000000000001": "worker-2",
}
kclConfig.WithManualShardMapping(shardMapping)

// Disable manual mapping (fallback to automatic)
kclConfig.WithManualShardMapping(nil)
```

## Important Notes

### 1. Shard Discovery

- Workers still discover all shards in the stream via `syncShard()`
- Only shards mapped to a worker will be processed by that worker
- Unmapped shards will be skipped (logged at debug level)

### 2. Worker ID Matching

- The `WorkerID` in the configuration must match the worker ID in the mapping
- Example: If mapping says `"shardId-000000000000": "worker-1"`, the worker must be configured with `WorkerID: "worker-1"`

### 3. Adding New Shards

When new shards are added to the stream:

1. **Automatic Mode**: KCL automatically rebalances shards across workers
2. **Manual Mode**: You must:
    - Update the `ShardToWorkerMapping` configuration
    - Redeploy/restart workers with the new mapping
    - The new shards will only be processed after the mapping is updated

### 4. Lease Management

- Lease acquisition still uses DynamoDB (or your configured checkpointer)
- Workers will only attempt to acquire leases for shards mapped to them
- Lease expiration and renewal work normally

### 5. Disabling Manual Mapping

To disable manual mapping and return to automatic mode:

```go
kclConfig.WithManualShardMapping(nil)
```

Or simply don't call `WithManualShardMapping()` at all.

### 6. Best Practices

1. **1:1 Mapping**: For dedicated goroutines per shard, use a 1:1 mapping:
   ```go
   shardMapping := map[string]string{
       "shardId-000000000000": "worker-1",
       "shardId-000000000001": "worker-2",
   }
   ```

2. **Multiple Shards per Worker**: You can map multiple shards to one worker:
   ```go
   shardMapping := map[string]string{
       "shardId-000000000000": "worker-1",
       "shardId-000000000001": "worker-1",
       "shardId-000000000002": "worker-2",
   }
   ```

3. **Consistent Configuration**: Ensure all workers in the same application use the same `ShardToWorkerMapping` configuration

4. **Monitoring**: Monitor worker logs to ensure shards are being assigned correctly:
   ```
   Shard shardId-000000000000 is mapped to this worker worker-1, attempting to acquire lease
   ```





## Try it out

### Prerequisites

- Install [Go](https://golang.org/)
- Install [docker](https://www.docker.com)
- Install [HyperMake](https://evo-cloud.github.io/hmake)
- Config [AWS CLI](https://docs.aws.amazon.com/cli/latest/userguide/cli-chap-getting-started.html)

Make sure hmake is version 1.3.1 or above and go is version 1.11 or above

```sh
hmake --version
1.3.1
```

Make sure to launch Docker daemon with specified DNS server `--dns DNS-SERVER-IP`

On Ubuntu, update the file `/etc/default/docker` to put `--dns DNS-SERVER-IP` in `DOCKER_OPTS`.

On Mac, set DNS in _Docker Preferences_ – _Daemon_ – _Insecure registries_

### Build & Run

```sh
hmake

# security scan
hmake scanast

# run test
hmake check

# run integration test
# update the worker_test.go to let it point to your Kinesis stream
hmake test
```

## Documentation

VMware-Go-KCL matches exactly the same interface and programming model from original Amazon KCL, the best place for getting reference, tutorial is from Amazon itself:

- [Developing Consumers Using the Kinesis Client Library](https://docs.aws.amazon.com/streams/latest/dev/developing-consumers-with-kcl.html)
- [Troubleshooting](https://docs.aws.amazon.com/streams/latest/dev/troubleshooting-consumers.html)
- [Advanced Topics](https://docs.aws.amazon.com/streams/latest/dev/advanced-consumers.html)

