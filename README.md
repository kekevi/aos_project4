# CS 6210 Project 4: MapReduce Infrastructure

> This file is part of your submission and is worth **1 point**.
>
> at a minimum include:
> - a short overview of what your project does
> - the overall execution flow of your system
> - key design decisions, especially how you handle slow workers or failed workers
> - how you tested the system
> - any external resources you used
>
> And anything to tell the TAs.

## Overview

This Map-Reduce library takes a list of input files, shards them into smaller-more manageable sections, and runs the user provided map and reduce functions. The map function is meant to produce a value for each key seen in the file, and the reduce value is meant to produce an aggregate value based on the resulting values produced by the map function. These reduce values are outputted in another output file.

This library is a simplified approach of the full MapReduce algorithm where all communication occurs using gRPC on the local machine with just a master-worker process architecture and the local file system used as an intermediate value store. In my specific implementation, I used a worker-pull model where the master process acts as a server to multiple worker processes who ask the master process for tasks.

## Execution Flow

Assume that the user has already defined and registered their map and reduce functions in the TaskFactory.

### On master process start

The master process is initiated by the user's actual program code. The actual MapReduce Master logic is triggered by the `MapReduce::run` function in the provided `mapreduce.cc` file.

1. The passed in `config.ini` file is read by `mapreduce_spec.h` and validated.
2. Then the input files specified in the config is sharded into multiple `FileShards` (i.e. file paritions)
3. The Master sets up the file system environment, creates map tasks and pushes it to a `TaskQueue`, and starts a grpc server.
4. The grpc server thread handles assigning tasks out as workers make requests.
5. At the same time, the main thread *ticks* (sleeps and wakes) to routinely clean the assigned tasks that haven't finished in time, and does this until all tasks are done.
    - This routine process is what allows failed workers to give up the task.
6. Then Master creates all of the reduce tasks and pushes it to the same TaskQueue.
7. Master redoes 5. until all reduce tasks are done.
8. Since all map and reduce tasks were said to be completed by the workers, we assume the entire MapReduce algorithm is done.

### On worker process start

The worker processes must be initalized separately from the user's actual program code.

1. Worker is initialized with a desired host, but we just treat it as an identifier since it's strictly a client.
2. `Worker::run` runs the following forever (until an uncaught exception or force quit):
3. Main thread - Get a task
4. Main thread - Asks an execution thread to handle the task
5. Execution thread - runs the map or reduce logic based on the task type
    - if map, it reads all of the input files and creates intermediate files. A value is emitted every time in form `{key}\t{value}\n` it sees a key (as specified by the user).
    - if reduce, it reads all of the intermediate files for the task's reduce_id. An aggregate value is emitted after all intermediate files are processed into an in-memory map. This aggregate value is emitted into the output directory.
6. Main thread - while execution thread is running, this ticks (randomly within bounds) to tell the Master of the execution's status. It's also in charge of terminating the execution thread if master tells it to.
7. Repeat this loop whenever a task completes (whether successfully or not).

## Design Decisions

- Worker pull model with Master as the server
    - This balances the complexity a bit better than a push model. This is because workers can dyamically contribute or "be lazy", without Master having to constantly check that each worker is up.
    - The drawback is that workers will have to tell master if they are still working, but this is simpler when a process only has to manage one at a time.

- Using synchronous grpc API
    - Unlike project 3 where we had to use gRPC's CompletionQueue async pattern, there is only a one-way dependency between master and worker without any long wait times due to downstream latency.
    - As a result, there is limited benefit to the overhead with managing parallel requests.
    - While it makes the server/client wrappers much easier to handle.

- Workers run two threads at a time
    - The primary thread is in charge of getting tasks from Master and notifying Master of progress as the Worker handles the task.
    - The child execution thread is what actually handles the task.
    - The complete, terminate atomic variables allow the two threads to communicate with each other.
    - Complete lets the primary thread know when the execution thread is done, and the status.
    - Terminate lets the execution thread to stop running due to some condition (timeout, master-requested cancellation, etc.).

- Master runs two threads at a time (implicitly by the grpc server)

- `taskqueue.h` holds the data structure for Master to juggle tasks
    - greatly improves the readability of Master
    - makes it easier to manage the moving of tasks in between assigned and pending
    - not thread-safe, so Master still has to manage mutex lock (mainly for flexibility while I was still developing taskqueue)
    - We use time-outs to clean tasks, this way a worker thread that's failed or is slow is treated equivalently and reassigned.

- The number of map tasks is equal to the number of shards
    - This was done for simplicity, however the proto and the worker logic does support a map task on multiple shards, which is useful if there are many small input files since a shard must be a subset of a file.

- Intermediate directory is within the output directory
    - Chosen since output directory needs to be accessible
    - Master is responsible for setting it up and clearing it at the end
    - Allows for not only the intermediate files, but also allows for temp intermediate files in case tasks need to be restarted (like with slow workers)

## Testing

No unit tests were created. I began in-depth testing after implementing the mapper logic to validate the communication between worker and master processes. 

To test, I modified the following fields from the provided `test/config.ini`:

```ini
n_workers=2
worker_ipaddr_ports=localhost:50051,localhost:50052
input_files=../test/input/testdata_1.txt,../test/input/testdata_2.txt,../test/input/testdata_3.txt
```

to make it simpler to launch, and I started two separate worker processes on my local machine (via a Dockerfile).

After running it, I cross-validate the results with this regex: `(?<![^ ,."'\n])Athens(?![^ ,."'\r\n])`. Where `Athens` is the key that I actually wanted to test.

This gave me a working version of the code, as validated by the Gradescope auto-grader. I then simulated slow Workers by using my `random_sleep_ms` helper function within the Worker's execution thread. After running a few times, I made sure the results matched.

## External Resources

- gRPC Examples [on github](https://github.com/grpc/grpc/blob/v1.85.0/examples/cpp/helloworld/greeter_client.cc)
- Gemini Chat, see [ai-logs.pdf](./ai-logs.pdf)