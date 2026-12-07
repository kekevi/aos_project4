#pragma once

#include <queue>
#include <chrono>
#include <stdexcept>
#include <grpcpp/grpcpp.h>

#include "mapreduce_spec.h"
#include "file_shard.h"
#include "masterworker.pb.h"
#include "masterworker.grpc.pb.h"
#include "constants.h"

typedef int64_t TaskId; // apparently `using` is actual cpp

struct TaskContext {
	TaskId task_id;
	std::string worker_id;
	masterworker::Task task;
	std::chrono::steady_clock::time_point progress_by; // ts when progress must be refreshed by

	TaskContext(TaskId task_id, std::string worker_id, masterworker::Task task) : task_id(task_id), worker_id(worker_id), task(task), progress_by(next_progress_ts()) {}
	TaskContext(TaskId task_id, std::string worker_id, masterworker::Task task, std::chrono::steady_clock::time_point initial_exp) : task_id(task_id), worker_id(worker_id), task(task), progress_by(initial_exp) {}
	static std::chrono::steady_clock::time_point next_progress_ts() {
		return std::chrono::steady_clock::now() + std::chrono::milliseconds(PROGRESS_PERIOD);
	}
};

/* CS6210_TASK: Handle all the bookkeeping that Master is supposed to do.
	This is probably the biggest task for this project, will test your understanding of map reduce */
class Master {
	public:
		/* DON'T change the function signature of this constructor */
		Master(const MapReduceSpec&, const std::vector<FileShard>&);

		/* DON'T change this function's signature */
		bool run();

	private:
		/* NOW you can add below, data members and member functions as per the need of your implementation*/
		class MasterServerImpl : public masterworker::MasterService::Service {
			public:
				explicit MasterServerImpl(Master& master) : master_(master) {};
				grpc::Status GetTask(grpc::ServerContext* context, const masterworker::GetTaskRequest* request, masterworker::GetTaskResponse* response) override {
					/* outline:
					1. acquire lock and see if there's a task available
					2a. if not, return task of task_type_none
					2b. if so, pop a task from the tasks, add it to the assigned_tasks with a new TaskContext
					*/
					masterworker::Task task;
					auto worker_id = request->info().id();
					{
						std::lock_guard<std::mutex> lock(master_.mtx_);
						if (master_.tasks.empty()) {
							task = NoneTask();
						} else {
							auto kv = master_.tasks.extract(master_.tasks.begin());
							auto task_id = kv.key();
							task = kv.mapped();
							master_.assigned_tasks[task_id] = TaskContext(task_id, worker_id, task);
						}
					}
					*response->mutable_task() = task;
					return grpc::Status::OK;
				}

  				grpc::Status NotifyProgress(grpc::ServerContext* context, const masterworker::NotifyProgressRequest* request, masterworker::NotifyProgressResponse* response) override {
					/* outline:
					1. check if the task_id is in assigned_tasks
					2a. if not, return ACTION_STOP (as task should not be continued)
					2b. if so, check the progress type
					3a. if UNSPECIFIED --> ignore + log
					3b. if WORKING --> update progress_by
					3c. if COMPLETED --> remove task from assigned
					3d. if FAILED --> re-enque task into tasks + log
					*/
					auto worker_id = request->info().id();
					{
						std::lock_guard<std::mutex> lock(master_.mtx_);
						if (master_.assigned_tasks)
					}
					return grpc::Status::OK;
				}
			private:
				masterworker::Task NoneTask() {
					masterworker::Task task;
					task.set_task_type(masterworker::Task::TASK_TYPE_NONE);
					return task;
				}
				Master& master_;
		};
		std::map<TaskId, masterworker::Task> tasks;
		std::map<TaskId, TaskContext> assigned_tasks;
		std::mutex mtx_;
		std::unique_ptr<grpc::Server> server_;

		/** Should be handled on a separate thread to allow for closing. */
		void RunServer() {
			MasterServerImpl service(*this);
			grpc::ServerBuilder builder;
			builder.AddListeningPort(std::string(MASTER_HOST), grpc::InsecureServerCredentials());
			builder.RegisterService(&service);
			auto server = builder.BuildAndStart();
			if (!server) {
				throw std::runtime_error("Failed to start Master server on " + std::string(MASTER_HOST));
			}

			{
				std::lock_guard<std::mutex> lock(mtx_);
				server_ = std::move(server);
			}

			server_->Wait();

			{
				std::lock_guard<std::mutex> lock(mtx_);
				server_.reset();
			}
		}
};


/* CS6210_TASK: This is all the information your master will get from the framework.
	You can populate your other class data members here if you want */
Master::Master(const MapReduceSpec& mr_spec, const std::vector<FileShard>& file_shards) {
	/*
	Outline:
	1. initialize a task queue to track what tasks have yet to be assigned; tracked by task.id
	2. initialize a list of tasks stored in a map
	3. will have to use a mutex when messing with it
	*/
}


/* CS6210_TASK: Here you go. once this function is called you will complete whole map reduce task and return true if succeeded */
bool Master::run() {
	/*
	Outline:
	1. generate map tasks
	2. spawn grpc server thread that's in charge of managing the tasks with workers
	3. routinely tick and clean assigned_tasks / tasks NOTE: re-enquing a task must create a new task id!
	4. continue until all tasks (tasks + assigned) is empty
	5. generate reduce tasks
	6. routinely tick and clean assigned_tasks / tasks NOTE: re-enquing a task must create a new task id!
	5. continue until all tasks (tasks + assigned) is empty
	6. done
	*/
	return true;
}