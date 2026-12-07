#pragma once

#include <queue>
#include <chrono>
#include <stdexcept>
#include <random>
#include <grpcpp/grpcpp.h>

#include "mapreduce_spec.h"
#include "file_shard.h"
#include "masterworker.pb.h"
#include "masterworker.grpc.pb.h"
#include "constants.h"

typedef int64_t TaskId; // apparently `using` is actual cpp

struct TaskContext {
	std::string worker_id;
	masterworker::Task task;
	std::chrono::steady_clock::time_point progress_by; // ts when progress must be refreshed by

	TaskContext(std::string worker_id, masterworker::Task task) : worker_id(worker_id), task(task), progress_by(next_progress_ts()) {}
	TaskContext(std::string worker_id, masterworker::Task task, std::chrono::steady_clock::time_point initial_exp) : worker_id(worker_id), task(task), progress_by(initial_exp) {}
	static std::chrono::steady_clock::time_point next_progress_ts() {
		return std::chrono::steady_clock::now() + std::chrono::milliseconds(PROGRESS_PERIOD);
	}
	static TaskId generate_task_id() {
		thread_local std::mt19937_64 rng{std::random_device{}()};
  		std::uniform_int_distribution<unsigned long> dist(0, 999999999);
		return dist(rng);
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
							master_.assigned_tasks[task_id] = TaskContext(worker_id, task);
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
					masterworker::NotifyProgressResponse::Action action = masterworker::NotifyProgressResponse::ACTION_CONTINUE;
					grpc::Status status = grpc::Status::OK;

					TaskId task_id = request->task_id();
					auto worker_id = request->info().id();
					auto progress_type = request->progress();
					{
						std::lock_guard<std::mutex> lock(master_.mtx_);
						if (!master_.assigned_tasks.count(task_id)) {
							action = masterworker::NotifyProgressResponse::ACTION_STOP;
						}
						auto& assigned_task = master_.assigned_tasks[task_id];
						if (assigned_task.worker_id != worker_id) {
							std::cerr << "Worker " << worker_id << " attempted to update a task not assigned to them." << std::endl;
							action = masterworker::NotifyProgressResponse::ACTION_STOP;
						} else {
							notify_valid_progress(&action, &status, task_id, worker_id, progress_type, assigned_task);
						}
					}
					response->set_action(action);
					return status;
				}
			private:
				Master& master_;
				masterworker::Task NoneTask() {
					masterworker::Task task;
					task.set_task_type(masterworker::Task::TASK_TYPE_NONE);
					return task;
				}
				/** helper logic for NotifyProgress */
				void notify_valid_progress(
					masterworker::NotifyProgressResponse::Action* action, 
					grpc::Status* status, 
					TaskId task_id, std::string& worker_id, masterworker::NotifyProgressRequest::Progress progress_type, TaskContext& assigned_task
				) {
					switch (progress_type) {
						case masterworker::NotifyProgressRequest::PROGRESS_UNSPECIFIED: {
							std::cerr << "Warning: worker " << worker_id << " passed unspecified progress" << std::endl;
							break;
						}
						case masterworker::NotifyProgressRequest::PROGRESS_WORKING: {
							assigned_task.progress_by = TaskContext::next_progress_ts();
							break;
						}
						case masterworker::NotifyProgressRequest::PROGRESS_COMPLETED: {
							master_.assigned_tasks.erase(task_id);
							break;
						}
						case masterworker::NotifyProgressRequest::PROGRESS_FAILED: {
							master_.requeue_assigned_task(task_id);
							break;
						}
						default: {
							std::cerr << "Worker " << worker_id << " passed unknown progress " << progress_type << std::endl;
							*action = masterworker::NotifyProgressResponse::ACTION_UNSPECIFIED;
							*status = grpc::Status::UNIMPLEMENTED;
						}
					}
				}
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

		/** 
		 * Requeues a task from the assigned_tasks map back to the queing tasks map.
		 * Assumes caller has ownership of the mutex.
		 * @returns false if task_id not found
		*/
		bool requeue_assigned_task(TaskId task_id) {
			if (!assigned_tasks.count(task_id)) {
				return false;
			}
			TaskContext assigned_task = assigned_tasks[task_id];
			TaskId new_task_id = TaskId::generate_task_id();
			tasks[new_task_id] = assigned_task.task;
			assigned_tasks.erase(task_id);
			// TODO: left off here
			return true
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