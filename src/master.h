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
						if (master_.tasks_.empty()) {
							task = NoneTask();
						} else {
							auto kv = master_.tasks_.extract(master_.tasks_.begin());
							auto task_id = kv.key();
							task = kv.mapped();
							master_.assigned_tasks_[task_id] = TaskContext(worker_id, task);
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
					TaskId task_id = request->task_id();
					auto worker_id = request->info().id();
					auto progress_type = request->progress();
					{
						std::lock_guard<std::mutex> lock(master_.mtx_);
						if (!master_.assigned_tasks_.count(task_id)) {
							response->set_action(masterworker::NotifyProgressResponse::ACTION_STOP);
							return grpc::Status::OK;
						}

						auto& assigned_task = master_.assigned_tasks_[task_id];
						if (assigned_task.worker_id != worker_id) {
							std::cerr << "Worker " << worker_id << " attempted to update a task not assigned to them." << std::endl;
							response->set_action(masterworker::NotifyProgressResponse::ACTION_STOP);
							return grpc::Status::OK;
						} 
						
						masterworker::NotifyProgressResponse::Action action = masterworker::NotifyProgressResponse::ACTION_CONTINUE;
						grpc::Status status = grpc::Status::OK;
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
								master_.assigned_tasks_.erase(task_id);
								break;
							}
							case masterworker::NotifyProgressRequest::PROGRESS_FAILED: {
								master_.requeue_assigned_task(task_id);
								action = masterworker::NotifyProgressResponse::ACTION_STOP;
								break;
							}
							default: {
								std::cerr << "Worker " << worker_id << " passed unknown progress " << progress_type << std::endl;
								action = masterworker::NotifyProgressResponse::ACTION_UNSPECIFIED;
								status = grpc::Status(grpc::StatusCode::UNIMPLEMENTED, "Unknown progress type");
							}
							response->set_action(action);
							return status;
						}
					}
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
					
				}
		};
		
		// initialization fields
		const MapReduceSpec& mr_spec_;
		const std::vector<FileShard>& file_shards_;
		
		// runtime data structures
		std::map<TaskId, masterworker::Task> tasks_;
		std::map<TaskId, TaskContext> assigned_tasks_;
		std::mutex mtx_;
		std::unique_ptr<MasterServerImpl> service_;
		std::unique_ptr<grpc::Server> server_;

		/** Starts server on grpc-managed thread. Reference server_ field to shutdown. */
		bool StartServer() {
			service_ = std::make_unique<MasterServerImpl>(*this);
			grpc::ServerBuilder builder;
			builder.AddListeningPort(std::string(MASTER_HOST), grpc::InsecureServerCredentials());
			builder.RegisterService(service_.get());

			server_ = builder.BuildAndStart();
			if (!server_) {
				std::cerr << "Failed to start Master server on " << MASTER_HOST << std::endl;
				return false;
			}
			return true;
		}

		/** 
		 * Requeues a task from the assigned_tasks map back to the queing tasks map.
		 * Assumes caller has ownership of the mutex.
		 * @returns false if task_id not found
		*/
		bool requeue_assigned_task(TaskId task_id) {
			auto kv = assigned_tasks_.find(task_id);
			if (kv == assigned_tasks_.end()) {
				return false;
			}
			TaskId new_task_id = generate_task_id();
			kv->second.task.set_id(new_task_id);
			tasks_[new_task_id] = kv->second.task;
			assigned_tasks_.erase(kv);
			return true;
		}

		std::atomic<TaskId> task_counter_{100};
		TaskId generate_task_id() {
			TaskId id = task_counter_.fetch_add(1);
			return id;
		}
};


/* CS6210_TASK: This is all the information your master will get from the framework.
	You can populate your other class data members here if you want */
Master::Master(const MapReduceSpec& mr_spec, const std::vector<FileShard>& file_shards) :
	mr_spec_(mr_spec), file_shards_(file_shards) {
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
	
	// TODO: generate and add map tasks

	if (!StartServer()) {
		return false;
	}
	
	// TODO: tick by PROGRESS_PERIOD until assigned_tasks + tasks are empty

	// TODO: generate and add reduce tasks

	// TODO: tick by PROGRESS_PERIOD until assigned_tasks + tasks are empty

	// TODO: end server
	server_->Shutdown();
	return true;
}