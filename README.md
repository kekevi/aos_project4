# CS 6210 Project 4: MapReduce Infrastructure

TODO: replace this file with explanation content

> This file is part of your submission and is worth **1 point**.

at a minimum include:
- a short overview of what your project does
- the overall execution flow of your system
- key design decisions, especially how you handle slow workers or failed workers
- how you tested the system
- any external resources you used

And anything to tell the TAs.

## Overview

## Execution Flow

## Design Decisions

## Testing

No unit tests were created. I began in-depth testing after implementing the mapper logic to validate the communication between worker and master processes. 

To test, I modified the following fields from the provided `test/config.ini`:

```ini
n_workers=2
worker_ipaddr_ports=localhost:50051,localhost:50052
input_files=../test/input/testdata_1.txt,../test/input/testdata_2.txt,../test/input/testdata_3.txt
```

to it simpler to launch, and I started two separate worker processes.

## External Resources

- gRPC Examples
- Gemini Chat 